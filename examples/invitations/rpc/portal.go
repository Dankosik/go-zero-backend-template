package invitationsrpc

import (
	"context"
	"errors"
	"net/http"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/internal/types"
	"example.com/backend/examples/invitations/rpc/gen/invitationsv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/web"
)

const maxPortalBytes = 4096

type PortalConfig struct {
	Server     local.Server
	TLS        web.TLS
	Profile    identity.Profile
	TargetName string
	Now        func() time.Time
	Ready      func(context.Context) bool
}

func MountPortal(ctx context.Context, cfg PortalConfig, trust *identity.Trust, exchanger *delegation.Exchanger, client invitationsv1.InvitationsServiceClient) (*web.Server, error) {
	if exchanger == nil || client == nil || cfg.TargetName == "" || !exchanger.HasTarget(cfg.TargetName) {
		return nil, errors.New("invitations portal requires an exchanger with the target name and an RPC client")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	auth, err := identity.Bearer(trust, cfg.Profile, string(svc.GetInvitation))
	if err != nil {
		return nil, err
	}
	limit := min(cfg.Server.MaxBytes, maxPortalBytes)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/invitations", createPortalHandler(limit, cfg.TargetName, cfg.Now, exchanger, client))
	mux.HandleFunc("GET /v1/invitations/{id}", getPortalHandler(cfg.TargetName, cfg.Now, exchanger, client))
	opts := []web.Option{
		web.WithTLS(cfg.TLS),
		web.WithAuth(ctx, auth, func(ctx context.Context) bool { return trust.Ready(ctx) == nil }),
	}
	if cfg.Ready != nil {
		opts = append(opts, web.WithReady(cfg.Ready))
	}
	return web.New(cfg.Server, mux, opts...)
}

func createPortalHandler(limit int64, target string, now func() time.Time, exchanger *delegation.Exchanger, client invitationsv1.InvitationsServiceClient) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := identity.Caller(r.Context())
		if !ok {
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		if !caller.HasScope(string(svc.CreateInvitation)) || !caller.HasScope(string(svc.GetInvitation)) {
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
		if req.Email == nil || !strict.ValidBareEmail(*req.Email) {
			web.Problem(w, http.StatusBadRequest)
			return
		}

		stageCtx, cancel := rpcclient.WithReserve(r.Context(), local.CallerReserve)
		defer cancel()

		creds, err := exchanger.Exchange(stageCtx, target, string(svc.CreateInvitation), string(svc.GetInvitation))
		if err != nil {
			delegation.WriteExchangeProblem(w, r, err)
			return
		}
		var trailer metadata.MD
		reply, err := client.CreateInvitation(stageCtx, &invitationsv1.CreateInvitationRequest{
			IdempotencyKey: new(key),
			Email:          new(*req.Email),
		}, grpc.PerRPCCredentials(creds), grpc.Trailer(&trailer))
		if err != nil {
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
		web.JSON(w, http.StatusCreated, types.Created{ID: reply.GetId()}, "/v1/invitations/"+reply.GetId())
	}
}

func getPortalHandler(target string, now func() time.Time, exchanger *delegation.Exchanger, client invitationsv1.InvitationsServiceClient) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := identity.Caller(r.Context())
		if !ok {
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		if !caller.HasScope(string(svc.GetInvitation)) {
			web.Problem(w, http.StatusForbidden)
			return
		}
		if !web.NoBody(w, r) {
			return
		}
		id := r.PathValue("id")
		if !strict.ValidUUID(id) || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
			web.Problem(w, http.StatusBadRequest)
			return
		}

		stageCtx, cancel := rpcclient.WithReserve(r.Context(), local.CallerReserve)
		defer cancel()

		creds, err := exchanger.Exchange(stageCtx, target, string(svc.GetInvitation))
		if err != nil {
			delegation.WriteExchangeProblem(w, r, err)
			return
		}
		var trailer metadata.MD
		reply, err := client.GetInvitation(stageCtx, &invitationsv1.GetInvitationRequest{
			Id: new(id),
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
		if reply.GetId() != id || !strict.ValidBareEmail(reply.GetEmail()) {
			web.Problem(w, http.StatusBadGateway)
			return
		}
		web.JSON(w, http.StatusOK, types.Invitation{ID: reply.GetId(), Email: reply.GetEmail()}, "")
	}
}
