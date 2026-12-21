package invitationsrpc

import (
	"context"
	"errors"
	"net/http"
	"time"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/internal/types"
	"example.com/backend/examples/invitations/rpc/gen/invitationsv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"

	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	maxPortalBytes  = 4096
	responseReserve = 50 * time.Millisecond
)

type PortalConfig struct {
	Server     local.Server
	TLS        web.TLS
	Profile    identity.Profile
	TargetName string
	Now        func() time.Time
	Ready      func(context.Context) bool
}

func MountPortal(ctx context.Context, cfg PortalConfig, trust *identity.Trust, exchanger *delegation.Exchanger, client invitationsv1.InvitationsServiceClient) (*web.Server, error) {
	if exchanger == nil || client == nil || cfg.TargetName == "" {
		return nil, errors.New("invitations portal requires an exchanger, RPC client and target name")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	auth, err := identity.Bearer(trust, cfg.Profile, string(svc.GetInvitation))
	if err != nil {
		return nil, err
	}
	server, err := web.NewProtectedWithMiddleware(ctx, "invitations-portal", cfg.Server, cfg.TLS, auth,
		func(ctx context.Context) bool { return trust.Ready(ctx) == nil }, cfg.Ready)
	if err != nil {
		return nil, err
	}
	limit := min(cfg.Server.MaxBytes, maxPortalBytes)
	server.Routes.AddRoutes([]rest.Route{{
		Method:  http.MethodPost,
		Path:    "/v1/invitations",
		Handler: createPortalHandler(limit, cfg.TargetName, cfg.Now, exchanger, client),
	}})
	return server, nil
}

func createPortalHandler(limit int64, target string, now func() time.Time, exchanger *delegation.Exchanger, client invitationsv1.InvitationsServiceClient) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := identity.Caller(r.Context())
		if !ok {
			web.ObserveAccess(w, "unknown", "missing_caller")
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		if !caller.HasScope(string(svc.CreateInvitation)) || !caller.HasScope(string(svc.GetInvitation)) {
			web.ObserveAccess(w, "user", "action_denied")
			web.Problem(w, http.StatusForbidden)
			return
		}
		key, err := idempotency.Key(r.Header)
		if err != nil {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		var req types.CreateInvitationRequest
		if !web.Decode(w, r, limit, &req) {
			return
		}
		if req.Email == nil || !validEmail(*req.Email) {
			web.Problem(w, http.StatusBadRequest)
			return
		}

		stageCtx, cancel := peer.WithReserve(r.Context(), responseReserve)
		defer cancel()

		creds, err := exchanger.Exchange(stageCtx, target, string(svc.CreateInvitation), string(svc.GetInvitation))
		if err != nil {
			writeExchangeProblem(w, r, err)
			return
		}
		reply, err := client.CreateInvitation(stageCtx, &invitationsv1.CreateInvitationRequest{
			IdempotencyKey: new(key),
			Email:          new(*req.Email),
		}, grpc.PerRPCCredentials(creds))
		if err != nil {
			writeRPCWriteProblem(w, r, creds, now, err)
			return
		}
		if !validUUID(reply.GetId()) {
			web.Problem(w, http.StatusBadGateway)
			return
		}
		web.ObserveAccess(w, "user", "allowed")
		web.JSON(w, http.StatusCreated, types.Created{ID: reply.GetId()}, "/v1/invitations/"+reply.GetId())
	}
}

func writeExchangeProblem(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, context.Canceled) && r.Context().Err() != nil:
		return
	case errors.Is(err, identity.ErrMissingSubject):
		web.ObserveAccess(w, "unknown", "missing_caller")
		web.Problem(w, http.StatusInternalServerError)
	case errors.Is(err, identity.ErrExpired), errors.Is(err, identity.ErrInvalid):
		w.Header().Set("WWW-Authenticate", "Bearer")
		web.Problem(w, http.StatusUnauthorized)
	case errors.Is(err, identity.ErrScopeDenied), errors.Is(err, identity.ErrExchangeDenied):
		web.ObserveAccess(w, "user", "action_denied")
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, identity.ErrInvalidReply):
		web.Problem(w, http.StatusBadGateway)
	case errors.Is(err, context.DeadlineExceeded):
		web.Problem(w, http.StatusGatewayTimeout)
	default:
		web.DependencyUnavailable(w)
	}
}

func writeRPCWriteProblem(w http.ResponseWriter, r *http.Request, creds delegation.Credentials, now func() time.Time, err error) {
	switch status.Code(err) {
	case codes.InvalidArgument:
		web.Problem(w, http.StatusBadRequest)
	case codes.PermissionDenied:
		web.ObserveAccess(w, "user", "action_denied")
		web.Problem(w, http.StatusForbidden)
	case codes.FailedPrecondition:
		web.ObserveAccess(w, "user", "allowed")
		web.PayloadMismatch(w)
	case codes.Unauthenticated:
		if !creds.Access().ExpiresAt.After(now()) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			web.Problem(w, http.StatusUnauthorized)
			return
		}
		web.DependencyUnavailable(w)
	case codes.Unavailable:
		web.DependencyUnavailable(w)
	case codes.Canceled:
		if r.Context().Err() != nil {
			return
		}
		web.OutcomeUnknown(w)
	default:
		web.OutcomeUnknown(w)
	}
}
