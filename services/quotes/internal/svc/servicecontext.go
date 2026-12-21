package svc

import (
	"context"

	"example.com/backend/internal/gen/ratesv1"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/services/quotes/internal/config"

	"google.golang.org/grpc"
)

type ServiceContext struct {
	Config config.Config

	Rates ratesv1.RatesServiceClient
	conn  *grpc.ClientConn
}

func NewServiceContext(c config.Config) (*ServiceContext, error) {
	conn, err := peer.Connect(c.Config, c.Peers.Rates)
	if err != nil {
		return nil, err
	}
	return &ServiceContext{Config: c, Rates: ratesv1.NewRatesServiceClient(conn), conn: conn}, nil
}

func (s *ServiceContext) Ready(ctx context.Context) bool {
	return peer.Ready(ctx, s.conn)
}

func (s *ServiceContext) Close() error {
	return s.conn.Close()
}
