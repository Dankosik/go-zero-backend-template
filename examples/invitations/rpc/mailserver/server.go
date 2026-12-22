package mailserver

import (
	"context"
	"errors"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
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

type Config struct {
	Postgres postgres.Config
	RPC      ServerConfig
}

type ServerConfig struct {
	Server       local.Server
	TLS          peer.TLS
	AllowedPeers []string
}

type Handler struct {
	invitationsmailv1.UnimplementedInvitationsMailServiceServer
	inv svc.Invitations
}

func NewHandler(inv svc.Invitations) (*Handler, error) {
	if inv.DB == nil {
		return nil, errors.New("invitations mail RPC requires a database pool")
	}
	return &Handler{inv: inv}, nil
}

func NewServer(ctx context.Context, cfg ServerConfig, inv svc.Invitations) (*zrpc.RpcServer, error) {
	handler, err := NewHandler(inv)
	if err != nil {
		return nil, err
	}
	serviceOnly, err := peer.ServiceOnlyInterceptor(cfg.AllowedPeers, []string{
		invitationsmailv1.InvitationsMailService_GetInvitationMailData_FullMethodName,
		health.Health_Check_FullMethodName,
	})
	if err != nil {
		return nil, err
	}
	server, err := peer.NewTLSServer("invitations-mail-rpc", cfg.Server, cfg.TLS, cfg.AllowedPeers, func(g *grpc.Server) {
		invitationsmailv1.RegisterInvitationsMailServiceServer(g, handler)
	})
	if err != nil {
		return nil, err
	}
	if err := inv.CheckStartup(ctx); err != nil {
		return nil, err
	}
	server.AddUnaryInterceptors(serviceOnly, readinessInterceptor(inv))
	return server, nil
}

func readinessInterceptor(inv svc.Invitations) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		if info.FullMethod == health.Health_Check_FullMethodName && !inv.Ready(ctx) {
			return &health.HealthCheckResponse{Status: health.HealthCheckResponse_NOT_SERVING}, nil
		}
		return handle(ctx, req)
	}
}

func (h *Handler) GetInvitationMailData(ctx context.Context, req *invitationsmailv1.GetInvitationMailDataRequest) (*invitationsmailv1.GetInvitationMailDataResponse, error) {
	if h == nil || h.inv.DB == nil {
		return nil, status.Error(codes.Unavailable, "unavailable")
	}
	if _, ok := peer.Identity(ctx); !ok {
		peer.ObserveAccess(ctx, "service", "peer_denied")
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	id := req.GetInvitationId()
	if !validUUID(id) {
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	}
	src, err := h.inv.MailSource(ctx, id)
	if err != nil {
		return nil, mapError(ctx, err)
	}
	if src.AccessRevoked {
		return &invitationsmailv1.GetInvitationMailDataResponse{
			InvitationId: new(src.ID),
			Status:       invitationsmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_REVOKED.Enum(),
		}, nil
	}
	return &invitationsmailv1.GetInvitationMailDataResponse{
		InvitationId:   new(src.ID),
		Status:         invitationsmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
		RecipientEmail: new(src.Email),
	}, nil
}

func mapError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, svc.ErrNotFound):
		return status.Error(codes.NotFound, "not_found")
	case errors.Is(err, svc.ErrSourceTimeout), errors.Is(err, svc.ErrDependencyTimeout):
		peer.ObserveAccess(ctx, "service", "source_timeout")
		return status.Error(codes.DeadlineExceeded, "timeout")
	case errors.Is(err, svc.ErrSourceUnavailable), errors.Is(err, svc.ErrDependencyUnavailable):
		peer.ObserveAccess(ctx, "service", "source_unavailable")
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
