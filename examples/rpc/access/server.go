package rpcaccess

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	health "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/runtime"
)

type Grant = delegation.Grant

const (
	ServiceOnly  = delegation.ServiceOnly
	RequiresUser = delegation.RequiresUser
)

type Profile struct {
	ClientDNS         string
	CheckHealth       bool
	GetRate           Grant
	Trust             *identity.Trust
	Audience          string
	DelegatorClientID string
}

func NewServer(c local.Server, tls peer.TLS, profile Profile, rates ratesv1.RatesServiceServer) (*peer.Server, error) {
	if rates == nil {
		return nil, errors.New("rates service implementation is required")
	}
	methods := make(map[string]delegation.Grant)
	if profile.CheckHealth {
		methods[health.Health_Check_FullMethodName] = ServiceOnly
	}
	if profile.GetRate != 0 {
		methods[ratesv1.RatesService_GetRate_FullMethodName] = profile.GetRate
	}
	guard, err := delegation.NewServer(profile.Trust, delegation.ServerConfig{
		Audience: profile.Audience,
		Peers: map[string]delegation.PeerPolicy{
			profile.ClientDNS: {
				ClientID: profile.DelegatorClientID,
				Methods:  methods,
			},
		},
	})
	if err != nil {
		return nil, err
	}
	return peer.NewTLSServer("rates", c, tls, guard.AllowedPeers(), func(g *grpc.Server) {
		ratesv1.RegisterRatesServiceServer(g, rates)
	}, peer.WithUnaryInterceptors(guard.UnaryServerInterceptor()), peer.WithReadiness(func(ctx context.Context) bool {
		return profile.GetRate != RequiresUser || profile.Trust.Ready(ctx) == nil
	}))
}
