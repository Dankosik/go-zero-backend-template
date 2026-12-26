package bookingrpc

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/examples/booking/rpc/gen/bookingv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/strict"
)

type Delivery = svc.Delivery

type ServerConfig struct {
	Server   local.Server
	TLS      peer.TLS
	Audience string
	Peers    map[string]delegation.PeerPolicy
	Delivery *Delivery
}

type Handler struct {
	bookingv1.UnimplementedBookingServiceServer
	reservations svc.Reservations
}

func NewServer(ctx context.Context, cfg ServerConfig, trust *identity.Trust, pool *pgxpool.Pool) (server *peer.Server, closeResources func(), err error) {
	if err := cfg.Server.Validate(); err != nil {
		return nil, nil, err
	}
	if err := svc.ValidateWriteTimeout(cfg.Server.TimeoutMillis); err != nil {
		return nil, nil, err
	}
	guard, err := delegation.NewServer(trust, delegation.ServerConfig{
		Audience: cfg.Audience,
		Peers:    cfg.Peers,
	})
	if err != nil {
		return nil, nil, err
	}
	handler := new(Handler)
	resources, err := proc.Assemble(func(extra *proc.Scope) error {
		reservations, err := svc.NewReservations(extra, pool, cfg.Delivery)
		if err != nil {
			return err
		}
		handler.reservations = reservations
		if err := reservations.CheckSchema(ctx); err != nil {
			return err
		}
		return extra.Require(reservations.CheckAccess)
	})
	if err == nil {
		err = resources.CheckAccess(ctx)
	}
	if err != nil {
		resources.Close()
		return nil, nil, err
	}
	server, err = peer.NewTLSServer(cfg.Server, cfg.TLS, guard.AllowedPeers(), func(g *grpc.Server) {
		bookingv1.RegisterBookingServiceServer(g, handler)
	}, peer.WithUnaryInterceptors(guard.UnaryServerInterceptor()), peer.WithReadiness(func(ctx context.Context) bool {
		return (trust == nil || trust.Ready(ctx) == nil) && resources.CheckAccess(ctx) == nil
	}))
	if err != nil {
		resources.Close()
		return nil, nil, err
	}
	return server, resources.Close, nil
}

func (h *Handler) authorizeStaff(ctx context.Context, required []string) (svc.Staff, error) {
	if h == nil || h.reservations.Pool == nil {
		peer.MarkUncommitted(ctx)
		return svc.Staff{}, status.Error(codes.Unavailable, "unavailable")
	}
	d, ok := delegation.Caller(ctx)
	if !ok {
		peer.MarkUncommitted(ctx)
		return svc.Staff{}, status.Error(codes.Internal, "internal")
	}
	deny := func() (svc.Staff, error) {
		return svc.Staff{}, status.Error(codes.PermissionDenied, "forbidden")
	}
	if !d.Access.HasAllScopes(required) {
		return deny()
	}
	customerID, err := svc.CustomerID(ctx, h.reservations.Pool, d.Access.Issuer, d.Access.Subject)
	if errors.Is(err, pgx.ErrNoRows) {
		return deny()
	}
	if err != nil {
		return svc.Staff{}, rpcError(ctx, err)
	}
	member, err := h.reservations.OfficeStaff(ctx, customerID)
	if errors.Is(err, pgx.ErrNoRows) {
		return deny()
	}
	if err != nil {
		return svc.Staff{}, rpcError(ctx, err)
	}
	return member, nil
}

func (h *Handler) CreateReservation(ctx context.Context, req *bookingv1.CreateReservationRequest) (*bookingv1.CreateReservationResponse, error) {
	member, err := h.authorizeStaff(ctx, svc.CreateScopes())
	if err != nil {
		return nil, err
	}
	key := req.GetRequestKey()
	room := req.GetRoom()
	if !strict.ValidUUID(key) || room == "" {
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	}
	id, err := h.reservations.Reserve(ctx, member, key, room)
	if err != nil {
		return nil, rpcError(ctx, err)
	}
	return &bookingv1.CreateReservationResponse{Id: new(id)}, nil
}

func (h *Handler) GetReservation(ctx context.Context, req *bookingv1.GetReservationRequest) (*bookingv1.GetReservationResponse, error) {
	member, err := h.authorizeStaff(ctx, svc.ReadScopes())
	if err != nil {
		return nil, err
	}
	rawID := req.GetId()
	id, ok := strict.ParseUUID(rawID)
	if !ok {
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	}
	room, err := h.reservations.GetReservation(ctx, member, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, status.Error(codes.NotFound, "not_found")
	}
	if err != nil {
		return nil, rpcError(ctx, err)
	}
	return &bookingv1.GetReservationResponse{Id: new(rawID), Room: new(room)}, nil
}

func rpcError(ctx context.Context, err error) error {
	aborted := errors.Is(err, postgres.ErrCommitAborted)
	kind, _ := postgres.Classify(ctx, err)
	switch {
	case command.IsOutcomeUnknown(err):
		return status.Error(codes.Internal, "outcome_unknown")
	case errors.Is(err, svc.ErrRoomDenied):
		return status.Error(codes.PermissionDenied, "forbidden")
	case errors.Is(err, svc.ErrOccupied):
		return status.Error(codes.AlreadyExists, "conflict")
	case errors.Is(err, idempotency.ErrMismatch):
		return status.Error(codes.FailedPrecondition, "idempotency_payload_mismatch")
	case (errors.Is(err, context.Canceled) || kind == postgres.Canceled) && (ctx.Err() != nil || !aborted):
		if ctx.Err() == nil {
			peer.MarkUncommitted(ctx)
		}
		return status.Error(codes.Canceled, "canceled")
	case errors.Is(err, context.DeadlineExceeded) || kind == postgres.Timeout:
		peer.MarkUncommitted(ctx)
		return status.Error(codes.DeadlineExceeded, "timeout")
	case kind == postgres.Unavailable || kind == postgres.Target || aborted:
		peer.MarkUncommitted(ctx)
		return status.Error(codes.Unavailable, "dependency_unavailable")
	default:
		peer.MarkUncommitted(ctx)
		return status.Error(codes.Internal, "internal")
	}
}
