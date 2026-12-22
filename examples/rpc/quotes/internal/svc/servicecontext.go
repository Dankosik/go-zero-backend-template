package svc

import (
	"context"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/examples/rpc/quotes/internal/config"
	"example.com/backend/internal/platform/peer"

	"google.golang.org/grpc"
)

type ServiceContext struct {
	Config config.Config

	Rates ratesv1.RatesServiceClient
	conn  *grpc.ClientConn
}

func NewServiceContext(c config.Config) (*ServiceContext, error) {
	conn, err := peer.ConnectNamed("rates", c.Config, c.Peers.Rates)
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
