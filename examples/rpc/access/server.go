package rpcaccess

import (
	"context"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/runtime"

	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type Grant uint8

const (
	ServiceOnly Grant = iota + 1
	RequiresUser
)

type Profile struct {
	ClientDNS   string
	CheckHealth bool
	GetRate     Grant
}

func NewServer(c local.Server, tls peer.TLS, profile Profile, rates ratesv1.RatesServiceServer) (*zrpc.RpcServer, error) {
	server, err := peer.NewTLSServer("rates", c, tls, []string{profile.ClientDNS}, func(g *grpc.Server) {
		ratesv1.RegisterRatesServiceServer(g, rates)
	})
	if err != nil {
		return nil, err
	}
	server.AddUnaryInterceptors(profile.authorize)
	return server, nil
}

func (p Profile) grant(method string) Grant {
	switch method {
	case health.Health_Check_FullMethodName:
		if p.CheckHealth {
			return ServiceOnly
		}
	case ratesv1.RatesService_GetRate_FullMethodName:
		return p.GetRate
	}
	return 0
}

func (p Profile) authorize(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
	grant := p.grant(info.FullMethod)
	if grant != ServiceOnly && grant != RequiresUser {
		peer.ObserveAccess(ctx, "service", "peer_denied")
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	md, _ := metadata.FromIncomingContext(ctx)
	for key := range md {
		switch key {
		case ":authority", "content-type", "user-agent", "grpc-accept-encoding", "traceparent", "tracestate":
		default:
			peer.ObserveAccess(ctx, "service", "delegation_denied")
			return nil, status.Error(codes.Unauthenticated, "unauthorized")
		}
	}
	if grant == RequiresUser {
		peer.ObserveAccess(ctx, "service", "caller_kind_denied")
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	peer.ObserveAccess(ctx, "service", "allowed")
	return handle(ctx, req)
}
