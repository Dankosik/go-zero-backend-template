package portal

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/examples/booking/internal/types"
	"example.com/backend/examples/booking/rpc/gen/bookingv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/web"
)

const maxPortalBytes = 4096

type Config struct {
	Server     local.Server
	TLS        web.TLS
	Profile    identity.Profile
	TargetName string
	Now        func() time.Time
	Ready      func(context.Context) bool
}

func Mount(ctx context.Context, cfg Config, trust *identity.Trust, exchanger *delegation.Exchanger, client bookingv1.BookingServiceClient) (*web.Server, error) {
	if exchanger == nil || client == nil || cfg.TargetName == "" || !exchanger.HasTarget(cfg.TargetName) {
		return nil, errors.New("booking portal requires an exchanger with the target name and an RPC client")
	}
	const reserved = svc.WriteReserve + local.CallerReserve
	if cfg.Server.TimeoutMillis <= reserved.Milliseconds() {
		return nil, fmt.Errorf("booking portal TimeoutMillis must exceed %d for reservation writes", reserved.Milliseconds())
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	auth, err := identity.Bearer(trust, cfg.Profile, "booking.read")
	if err != nil {
		return nil, err
	}
	server, err := web.NewProtected(ctx, "booking-portal", cfg.Server, cfg.TLS, auth, cfg.Ready)
	if err != nil {
		return nil, err
	}
	limit := min(cfg.Server.MaxBytes, maxPortalBytes)
	server.Routes.AddRoutes([]rest.Route{
		{
			Method:  http.MethodPost,
			Path:    "/v1/reservations",
			Handler: createPortalHandler(limit, cfg.TargetName, cfg.Now, exchanger, client),
		},
		{
			Method:  http.MethodGet,
			Path:    "/v1/reservations/:id",
			Handler: getPortalHandler(cfg.TargetName, cfg.Now, exchanger, client),
		},
	})
	return server, nil
}

func createPortalHandler(limit int64, target string, now func() time.Time, exchanger *delegation.Exchanger, client bookingv1.BookingServiceClient) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := identity.Caller(r.Context())
		if !ok {
			web.ObserveAccess(w, local.CallerUnknown, local.AccessMissingCaller)
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		if !caller.HasScope("booking.read") || !caller.HasScope("booking.write") {
			web.ObserveAccess(w, local.CallerUser, local.AccessActionDenied)
			web.Problem(w, http.StatusForbidden)
			return
		}
		if r.URL.RawQuery != "" {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		key, err := idempotency.Key(r.Header)
		if err != nil {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		var req types.CreateReservationRequest
		if !web.Decode(w, r, limit, &req) {
			return
		}
		if req.Room == "" {
			web.Problem(w, http.StatusBadRequest)
			return
		}

		stageCtx, cancel := rpcclient.WithReserve(r.Context(), local.CallerReserve)
		defer cancel()

		creds, err := exchanger.Exchange(stageCtx, target, "booking.read", "booking.write")
		if err != nil {
			delegation.WriteExchangeProblem(w, r, err)
			return
		}
		var trailer metadata.MD
		reply, err := client.CreateReservation(stageCtx, &bookingv1.CreateReservationRequest{
			RequestKey: new(key),
			Room:       new(req.Room),
		}, grpc.PerRPCCredentials(creds), grpc.Trailer(&trailer))
		if err != nil {
			if status.Code(err) == codes.AlreadyExists {
				web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
				web.Problem(w, http.StatusConflict)
				return
			}
			delegation.WriteRPCWriteProblem(w, r, delegation.RPCFailure{
				Err:     err,
				Creds:   creds,
				Trailer: trailer,
				Now:     now,
			})
			return
		}
		if !strict.ValidUUID(reply.GetId()) {
			web.Problem(w, http.StatusBadGateway)
			return
		}
		web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
		web.JSON(w, http.StatusCreated, types.Created{ID: reply.GetId()}, "/v1/reservations/"+reply.GetId())
	}
}

func getPortalHandler(target string, now func() time.Time, exchanger *delegation.Exchanger, client bookingv1.BookingServiceClient) http.HandlerFunc {
	bind := web.Bind[types.GetReservationRequest]()
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := identity.Caller(r.Context())
		if !ok {
			web.ObserveAccess(w, local.CallerUnknown, local.AccessMissingCaller)
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		if !caller.HasScope("booking.read") {
			web.ObserveAccess(w, local.CallerUser, local.AccessActionDenied)
			web.Problem(w, http.StatusForbidden)
			return
		}
		var req types.GetReservationRequest
		if !bind(w, r, 0, &req) {
			return
		}
		if !strict.ValidUUID(req.ID) || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
			web.Problem(w, http.StatusBadRequest)
			return
		}

		stageCtx, cancel := rpcclient.WithReserve(r.Context(), local.CallerReserve)
		defer cancel()

		creds, err := exchanger.Exchange(stageCtx, target, "booking.read")
		if err != nil {
			delegation.WriteExchangeProblem(w, r, err)
			return
		}
		var trailer metadata.MD
		reply, err := client.GetReservation(stageCtx, &bookingv1.GetReservationRequest{
			Id: new(req.ID),
		}, grpc.PerRPCCredentials(creds), grpc.Trailer(&trailer))
		if err != nil {
			delegation.WriteRPCReadProblem(w, r, delegation.RPCFailure{
				Err:     err,
				Creds:   creds,
				Trailer: trailer,
				Now:     now,
			})
			return
		}
		if reply.GetId() != req.ID || reply.GetRoom() == "" {
			web.Problem(w, http.StatusBadGateway)
			return
		}
		web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
		web.JSON(w, http.StatusOK, types.Reservation{ID: reply.GetId(), Room: reply.GetRoom()}, "")
	}
}
