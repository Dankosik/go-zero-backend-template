package bookingrpc

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/examples/booking/rpc/gen/bookingv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

type Delivery = svc.Delivery

type ServerConfig struct {
	Server   local.Server
	TLS      peer.TLS
	Audience string
	Peers    map[string]delegation.PeerPolicy
}

type Handler struct {
	bookingv1.UnimplementedBookingServiceServer
	pool         *pgxpool.Pool
	afterReserve func(context.Context, pgx.Tx, string) error
}

func NewHandler(pool *pgxpool.Pool) (*Handler, error) {
	return NewHandlerWithDelivery(pool, nil)
}

func NewHandlerWithDelivery(pool *pgxpool.Pool, delivery *Delivery) (*Handler, error) {
	if pool == nil {
		return nil, errors.New("booking RPC requires a database pool")
	}
	if err := delivery.Validate(); err != nil {
		return nil, err
	}
	h := &Handler{pool: pool}
	if delivery != nil {
		h.afterReserve = delivery.Enqueue
	}
	return h, nil
}

func NewServer(ctx context.Context, cfg ServerConfig, trust *identity.Trust, pool *pgxpool.Pool) (*peer.Server, error) {
	return NewServerWithDelivery(ctx, cfg, trust, pool, nil)
}

func NewServerWithDelivery(ctx context.Context, cfg ServerConfig, trust *identity.Trust, pool *pgxpool.Pool, delivery *Delivery) (*peer.Server, error) {
	if err := svc.ValidateWriteTimeout(cfg.Server.TimeoutMillis); err != nil {
		return nil, err
	}
	handler, err := NewHandlerWithDelivery(pool, delivery)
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
	var accessSQL string
	if delivery != nil {
		accessSQL = delivery.AccessSQL
	}
	if err := svc.CheckReservationAccess(ctx, pool, accessSQL); err != nil {
		return nil, err
	}
	return peer.NewTLSServer("booking-rpc", cfg.Server, cfg.TLS, guard.AllowedPeers(), func(g *grpc.Server) {
		bookingv1.RegisterBookingServiceServer(g, handler)
	}, peer.WithUnaryInterceptors(guard.UnaryServerInterceptor()), peer.WithReadiness(func(ctx context.Context) bool {
		return (trust == nil || trust.Ready(ctx) == nil) && svc.CheckReservationAccess(ctx, pool, accessSQL) == nil
	}))
}

func (h *Handler) CreateReservation(ctx context.Context, req *bookingv1.CreateReservationRequest) (*bookingv1.CreateReservationResponse, error) {
	if h == nil || h.pool == nil {
		delegation.MarkUncommitted(ctx)
		return nil, status.Error(codes.Unavailable, "unavailable")
	}
	d, ok := delegation.Caller(ctx)
	if !ok {
		peer.ObserveAccess(ctx, "unknown", "missing_caller")
		return nil, status.Error(codes.Internal, "internal")
	}
	if !d.Access.HasScope("booking.read") || !d.Access.HasScope("booking.write") {
		peer.ObserveAccess(ctx, "delegated", "action_denied")
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	customerID, err := svc.CustomerID(ctx, h.pool, d.Access.Issuer, d.Access.Subject)
	if errors.Is(err, pgx.ErrNoRows) {
		peer.ObserveAccess(ctx, "delegated", "action_denied")
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	if err != nil {
		return nil, rpcError(ctx, err)
	}
	member, err := svc.OfficeStaff(ctx, h.pool, customerID)
	if errors.Is(err, pgx.ErrNoRows) {
		peer.ObserveAccess(ctx, "delegated", "action_denied")
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	if err != nil {
		return nil, rpcError(ctx, err)
	}
	key := req.GetRequestKey()
	room := req.GetRoom()
	if !validUUID(key) || room == "" {
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	}
	id, err := svc.Reserve(ctx, h.pool, member, key, room, h.afterReserve)
	if err != nil {
		return nil, rpcError(ctx, err)
	}
	peer.ObserveAccess(ctx, "delegated", "allowed")
	return &bookingv1.CreateReservationResponse{Id: new(id)}, nil
}

func (h *Handler) GetReservation(ctx context.Context, req *bookingv1.GetReservationRequest) (*bookingv1.GetReservationResponse, error) {
	if h == nil || h.pool == nil {
		delegation.MarkUncommitted(ctx)
		return nil, status.Error(codes.Unavailable, "unavailable")
	}
	d, ok := delegation.Caller(ctx)
	if !ok {
		peer.ObserveAccess(ctx, "unknown", "missing_caller")
		return nil, status.Error(codes.Internal, "internal")
	}
	if !d.Access.HasScope("booking.read") {
		peer.ObserveAccess(ctx, "delegated", "action_denied")
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	customerID, err := svc.CustomerID(ctx, h.pool, d.Access.Issuer, d.Access.Subject)
	if errors.Is(err, pgx.ErrNoRows) {
		peer.ObserveAccess(ctx, "delegated", "action_denied")
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	if err != nil {
		return nil, rpcError(ctx, err)
	}
	member, err := svc.OfficeStaff(ctx, h.pool, customerID)
	if errors.Is(err, pgx.ErrNoRows) {
		peer.ObserveAccess(ctx, "delegated", "action_denied")
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	if err != nil {
		return nil, rpcError(ctx, err)
	}
	rawID := req.GetId()
	id, err := uuid.Parse(rawID)
	if err != nil || id == uuid.Nil || id.String() != rawID {
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	}
	room, err := svc.GetReservation(ctx, h.pool, member, id)
	if errors.Is(err, pgx.ErrNoRows) {
		peer.ObserveAccess(ctx, "delegated", "resource_denied")
		return nil, status.Error(codes.NotFound, "not_found")
	}
	if err != nil {
		return nil, rpcError(ctx, err)
	}
	peer.ObserveAccess(ctx, "delegated", "allowed")
	return &bookingv1.GetReservationResponse{Id: new(rawID), Room: new(room)}, nil
}

func rpcError(ctx context.Context, err error) error {
	kind, _ := postgres.Classify(ctx, err)
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown):
		return status.Error(codes.Internal, "outcome_unknown")
	case errors.Is(err, svc.ErrRoomDenied):
		peer.ObserveAccess(ctx, "delegated", "resource_denied")
		return status.Error(codes.PermissionDenied, "forbidden")
	case errors.Is(err, svc.ErrOccupied):
		peer.ObserveAccess(ctx, "delegated", "allowed")
		return status.Error(codes.AlreadyExists, "conflict")
	case errors.Is(err, idempotency.ErrMismatch):
		peer.ObserveAccess(ctx, "delegated", "allowed")
		return status.Error(codes.FailedPrecondition, "idempotency_payload_mismatch")
	case errors.Is(err, context.DeadlineExceeded) || kind == postgres.Timeout:
		peer.ObserveAccess(ctx, "delegated", "source_timeout")
		delegation.MarkUncommitted(ctx)
		return status.Error(codes.DeadlineExceeded, "timeout")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "canceled")
	default:
		peer.ObserveAccess(ctx, "delegated", "source_unavailable")
		delegation.MarkUncommitted(ctx)
		return status.Error(codes.Unavailable, "dependency_unavailable")
	}
}

func validUUID(raw string) bool {
	id, err := uuid.Parse(raw)
	return err == nil && id != uuid.Nil && id.String() == raw
}
