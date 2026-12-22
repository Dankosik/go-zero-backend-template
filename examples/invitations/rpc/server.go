package invitationsrpc

import (
	"context"
	"errors"
	"net/mail"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/rpc/gen/invitationsv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"

	"github.com/google/uuid"
	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type ServerConfig struct {
	Server   local.Server
	TLS      peer.TLS
	TeamID   string
	Audience string
	Peers    map[string]delegation.PeerPolicy
}

type Handler struct {
	invitationsv1.UnimplementedInvitationsServiceServer
	teamID string
	inv    svc.Invitations
}

func NewHandler(teamID string, inv svc.Invitations) (*Handler, error) {
	if !validUUID(teamID) || inv.DB == nil {
		return nil, errors.New("invitations RPC requires a canonical team ID and database")
	}
	return &Handler{teamID: teamID, inv: inv}, nil
}

func NewServer(ctx context.Context, cfg ServerConfig, trust *identity.Trust, inv svc.Invitations) (*zrpc.RpcServer, error) {
	if cfg.Server.TimeoutMillis <= svc.WriteReserve.Milliseconds() {
		return nil, errors.New("TimeoutMillis must leave time for a write")
	}
	handler, err := NewHandler(cfg.TeamID, inv)
	if err != nil {
		return nil, err
	}
	guard, err := delegation.NewServer(trust, delegation.ServerConfig{
		Audience: cfg.Audience,
		Peers:    cfg.Peers,
	})
	if err != nil {
		return nil, err
	}
	if err := inv.CheckStartup(ctx); err != nil {
		return nil, err
	}
	server, err := peer.NewTLSServer("invitations-rpc", cfg.Server, cfg.TLS, guard.AllowedPeers(), func(g *grpc.Server) {
		invitationsv1.RegisterInvitationsServiceServer(g, handler)
	})
	if err != nil {
		return nil, err
	}
	server.AddUnaryInterceptors(
		guard.UnaryServerInterceptor(),
		readinessInterceptor(trust, inv),
	)
	return server, nil
}

func readinessInterceptor(trust *identity.Trust, inv svc.Invitations) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		if info.FullMethod == health.Health_Check_FullMethodName {
			if (trust != nil && trust.Ready(ctx) != nil) || !inv.Ready(ctx) {
				return &health.HealthCheckResponse{Status: health.HealthCheckResponse_NOT_SERVING}, nil
			}
		}
		return handle(ctx, req)
	}
}

func (h *Handler) CreateInvitation(ctx context.Context, req *invitationsv1.CreateInvitationRequest) (*invitationsv1.CreateInvitationResponse, error) {
	if h == nil || !validUUID(h.teamID) || h.inv.DB == nil {
		delegation.MarkUncommitted(ctx)
		return nil, status.Error(codes.Unavailable, "unavailable")
	}
	d, ok := delegation.Caller(ctx)
	if !ok {
		peer.ObserveAccess(ctx, "unknown", "missing_caller")
		return nil, status.Error(codes.Internal, "internal")
	}
	caller := svc.Caller{
		Kind:        svc.Delegated,
		TeamID:      h.teamID,
		CreateScope: d.Access.HasScope(string(svc.CreateInvitation)),
		ReadScope:   d.Access.HasScope(string(svc.GetInvitation)),
		Peer:        d.Peer,
		Delegator:   d.Delegator,
		PeerAction:  svc.CreateInvitation,
	}
	actor, err := h.inv.AuthorizeCaller(ctx, d.Access, caller, svc.CreateInvitation)
	if err != nil {
		return nil, rpcError(ctx, err)
	}
	key := req.GetIdempotencyKey()
	email := req.GetEmail()
	if !validUUID(key) || !validEmail(email) {
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	}
	opRef := idempotency.Scope{
		TenantID: actor.TenantID, PrincipalID: actor.PrincipalID,
		Operation: string(svc.CreateInvitation), Key: key,
	}.Ref()
	peer.ObserveOperation(ctx, opRef, "")
	ctx = local.WithOperationRef(ctx, opRef)
	if !svc.CanInviteEmail(email) {
		peer.ObserveAccess(ctx, "delegated", "resource_denied")
		peer.ObserveOperation(ctx, opRef, string(idempotency.OutcomeDenied))
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	created, outcome, err := h.inv.Create(ctx, actor, key, email)
	if err != nil {
		observeCreateError(ctx, opRef, err)
		return nil, rpcError(ctx, err)
	}
	peer.ObserveAccess(ctx, "delegated", "allowed")
	peer.ObserveOperation(ctx, opRef, string(outcome))
	return &invitationsv1.CreateInvitationResponse{Id: new(created.ID)}, nil
}

func observeCreateError(ctx context.Context, opRef string, err error) {
	var outcome string
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		outcome = string(idempotency.OutcomeUnknown)
	case errors.Is(err, idempotency.ErrMismatch):
		outcome = string(idempotency.OutcomeMismatch)
	case errors.Is(err, svc.ErrInProgress):
		outcome = string(idempotency.OutcomeInProgress)
	case errors.Is(err, svc.ErrReplayDenied), errors.Is(err, svc.ErrForbidden):
		outcome = string(idempotency.OutcomeDenied)
	case errors.Is(err, postgres.ErrCommitAborted):
		outcome = string(idempotency.OutcomeAborted)
	case errors.Is(err, svc.ErrSourceTimeout), errors.Is(err, svc.ErrDependencyTimeout), errors.Is(err, context.DeadlineExceeded):
		outcome = "timeout"
	case errors.Is(err, svc.ErrSourceUnavailable), errors.Is(err, svc.ErrDependencyUnavailable):
		outcome = "unavailable"
	case errors.Is(err, context.Canceled):
		outcome = "canceled"
	default:
		outcome = "failed"
	}
	peer.ObserveOperation(ctx, opRef, outcome)
}

func (h *Handler) GetInvitation(ctx context.Context, req *invitationsv1.GetInvitationRequest) (*invitationsv1.GetInvitationResponse, error) {
	if h == nil || !validUUID(h.teamID) || h.inv.DB == nil {
		delegation.MarkUncommitted(ctx)
		return nil, status.Error(codes.Unavailable, "unavailable")
	}
	d, ok := delegation.Caller(ctx)
	if !ok {
		peer.ObserveAccess(ctx, "unknown", "missing_caller")
		return nil, status.Error(codes.Internal, "internal")
	}
	caller := svc.Caller{
		Kind:        svc.Delegated,
		TeamID:      h.teamID,
		CreateScope: d.Access.HasScope(string(svc.CreateInvitation)),
		ReadScope:   d.Access.HasScope(string(svc.GetInvitation)),
		Peer:        d.Peer,
		Delegator:   d.Delegator,
		PeerAction:  svc.GetInvitation,
	}
	actor, err := h.inv.AuthorizeCaller(ctx, d.Access, caller, svc.GetInvitation)
	if err != nil {
		return nil, rpcError(ctx, err)
	}
	id := req.GetId()
	if !validUUID(id) {
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	}
	invitation, err := h.inv.Get(ctx, actor, id)
	if errors.Is(err, svc.ErrForbidden) {
		err = svc.ErrNotFound
	}
	if err != nil {
		return nil, rpcError(ctx, err)
	}
	peer.ObserveAccess(ctx, "delegated", "allowed")
	return &invitationsv1.GetInvitationResponse{Id: new(invitation.ID), Email: new(invitation.Email)}, nil
}

func rpcError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		return status.Error(codes.Internal, "outcome_unknown")
	case errors.Is(err, idempotency.ErrMismatch):
		peer.ObserveAccess(ctx, "delegated", "allowed")
		return status.Error(codes.FailedPrecondition, "idempotency_payload_mismatch")
	case errors.Is(err, svc.ErrReplayDenied):
		peer.ObserveAccess(ctx, "delegated", "replay_denied")
		return status.Error(codes.PermissionDenied, "forbidden")
	case errors.Is(err, svc.ErrForbidden):
		peer.ObserveAccess(ctx, "delegated", "action_denied")
		return status.Error(codes.PermissionDenied, "forbidden")
	case errors.Is(err, svc.ErrNotFound):
		peer.ObserveAccess(ctx, "delegated", "resource_denied")
		return status.Error(codes.NotFound, "not_found")
	case errors.Is(err, svc.ErrSourceTimeout), errors.Is(err, svc.ErrDependencyTimeout):
		peer.ObserveAccess(ctx, "delegated", "source_timeout")
		delegation.MarkUncommitted(ctx)
		return status.Error(codes.DeadlineExceeded, "timeout")
	case errors.Is(err, svc.ErrSourceUnavailable), errors.Is(err, svc.ErrDependencyUnavailable):
		peer.ObserveAccess(ctx, "delegated", "source_unavailable")
		delegation.MarkUncommitted(ctx)
		return status.Error(codes.Unavailable, "dependency_unavailable")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "canceled")
	default:
		return status.Error(codes.Internal, "internal")
	}
}

func validUUID(raw string) bool {
	id, err := uuid.Parse(raw)
	return err == nil && id != uuid.Nil && id.String() == raw
}

func validEmail(email string) bool {
	addr, err := mail.ParseAddress(email)
	return err == nil && addr.Name == "" && addr.Address == email
}
