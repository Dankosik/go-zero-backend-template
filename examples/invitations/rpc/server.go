package invitationsrpc

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/rpc/gen/invitationsv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/strict"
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
	if !strict.ValidUUID(teamID) || inv.DB == nil {
		return nil, errors.New("invitations RPC requires a canonical team ID and database")
	}
	return &Handler{teamID: teamID, inv: inv}, nil
}

func NewServer(ctx context.Context, cfg ServerConfig, trust *identity.Trust, inv svc.Invitations) (*peer.Server, error) {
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
	return peer.NewTLSServer("invitations-rpc", cfg.Server, cfg.TLS, guard.AllowedPeers(), func(g *grpc.Server) {
		invitationsv1.RegisterInvitationsServiceServer(g, handler)
	}, peer.WithUnaryInterceptors(guard.UnaryServerInterceptor()), peer.WithReadiness(func(ctx context.Context) bool {
		return (trust == nil || trust.Ready(ctx) == nil) && inv.Ready(ctx)
	}))
}

func (h *Handler) authorize(ctx context.Context, action svc.Action) (svc.Actor, error) {
	if h == nil || !strict.ValidUUID(h.teamID) || h.inv.DB == nil {
		delegation.MarkUncommitted(ctx)
		return svc.Actor{}, status.Error(codes.Unavailable, "unavailable")
	}
	d, ok := delegation.Caller(ctx)
	if !ok {
		peer.ObserveAccess(ctx, local.CallerUnknown, local.AccessMissingCaller)
		return svc.Actor{}, status.Error(codes.Internal, "internal")
	}
	caller := svc.Caller{
		Kind:        svc.Delegated,
		TeamID:      h.teamID,
		CreateScope: d.Access.HasScope(string(svc.CreateInvitation)),
		ReadScope:   d.Access.HasScope(string(svc.GetInvitation)),
		Peer:        d.Peer,
		Delegator:   d.Delegator,
		PeerAction:  action,
	}
	actor, err := h.inv.AuthorizeCaller(ctx, d.Access, caller, action)
	if err != nil {
		return svc.Actor{}, rpcError(ctx, err)
	}
	return actor, nil
}

func (h *Handler) CreateInvitation(ctx context.Context, req *invitationsv1.CreateInvitationRequest) (*invitationsv1.CreateInvitationResponse, error) {
	actor, err := h.authorize(ctx, svc.CreateInvitation)
	if err != nil {
		return nil, err
	}
	key := req.GetIdempotencyKey()
	email := req.GetEmail()
	if !strict.ValidUUID(key) || !strict.ValidBareEmail(email) {
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	}
	opRef := idempotency.Scope{
		TenantID: actor.TenantID, PrincipalID: actor.PrincipalID,
		Operation: string(svc.CreateInvitation), Key: key,
	}.Ref()
	peer.ObserveOperation(ctx, opRef, "")
	ctx = local.WithOperationRef(ctx, opRef)
	if !svc.CanInviteEmail(email) {
		peer.ObserveAccess(ctx, local.CallerDelegated, local.AccessResourceDenied)
		peer.ObserveOperation(ctx, opRef, local.OutcomeDenied)
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	created, outcome, err := h.inv.Create(ctx, actor, key, email)
	if err != nil {
		peer.ObserveOperation(ctx, opRef, svc.OperationOutcome(err))
		return nil, rpcError(ctx, err)
	}
	peer.ObserveAccess(ctx, local.CallerDelegated, local.AccessAllowed)
	peer.ObserveOperation(ctx, opRef, local.OperationOutcome(outcome))
	return &invitationsv1.CreateInvitationResponse{Id: new(created.ID)}, nil
}

func (h *Handler) GetInvitation(ctx context.Context, req *invitationsv1.GetInvitationRequest) (*invitationsv1.GetInvitationResponse, error) {
	actor, err := h.authorize(ctx, svc.GetInvitation)
	if err != nil {
		return nil, err
	}
	id := req.GetId()
	if !strict.ValidUUID(id) {
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	}
	invitation, err := h.inv.Get(ctx, actor, id)
	if errors.Is(err, svc.ErrForbidden) {
		err = svc.ErrNotFound
	}
	if err != nil {
		return nil, rpcError(ctx, err)
	}
	peer.ObserveAccess(ctx, local.CallerDelegated, local.AccessAllowed)
	return &invitationsv1.GetInvitationResponse{Id: new(invitation.ID), Email: new(invitation.Email)}, nil
}

func rpcError(ctx context.Context, err error) error {
	aborted := errors.Is(err, postgres.ErrCommitAborted)
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		return status.Error(codes.Internal, "outcome_unknown")
	case errors.Is(err, idempotency.ErrMismatch):
		peer.ObserveAccess(ctx, local.CallerDelegated, local.AccessAllowed)
		return status.Error(codes.FailedPrecondition, "idempotency_payload_mismatch")
	case errors.Is(err, svc.ErrReplayDenied):
		peer.ObserveAccess(ctx, local.CallerDelegated, local.AccessReplayDenied)
		return status.Error(codes.PermissionDenied, "forbidden")
	case errors.Is(err, svc.ErrForbidden):
		peer.ObserveAccess(ctx, local.CallerDelegated, local.AccessActionDenied)
		return status.Error(codes.PermissionDenied, "forbidden")
	case errors.Is(err, svc.ErrNotFound):
		peer.ObserveAccess(ctx, local.CallerDelegated, local.AccessResourceDenied)
		return status.Error(codes.NotFound, "not_found")
	case errors.Is(err, context.Canceled) && (ctx.Err() != nil || !aborted):
		return status.Error(codes.Canceled, "canceled")
	case errors.Is(err, svc.ErrDependencyTimeout), aborted && errors.Is(err, context.DeadlineExceeded):
		if errors.Is(err, svc.ErrSourceTimeout) {
			peer.ObserveAccess(ctx, local.CallerDelegated, local.AccessSourceTimeout)
		}
		delegation.MarkUncommitted(ctx)
		return status.Error(codes.DeadlineExceeded, "timeout")
	case errors.Is(err, svc.ErrDependencyUnavailable), aborted:
		if errors.Is(err, svc.ErrSourceUnavailable) {
			peer.ObserveAccess(ctx, local.CallerDelegated, local.AccessSourceUnavailable)
		}
		delegation.MarkUncommitted(ctx)
		return status.Error(codes.Unavailable, "dependency_unavailable")
	default:
		return status.Error(codes.Internal, "internal")
	}
}
