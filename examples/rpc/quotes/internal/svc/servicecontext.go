package svc

import (
	"context"

	"google.golang.org/grpc"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/examples/rpc/quotes/internal/config"
	"example.com/backend/internal/platform/peer/rpcclient"
)

type ServiceContext struct {
	Config config.Config

	Rates ratesv1.RatesServiceClient
	conn  *grpc.ClientConn
}

func NewServiceContext(c config.Config) (*ServiceContext, error) {
	if err := c.Peers.Rates.Validate(c.Config); err != nil {
		return nil, err
	}
	conn, err := rpcclient.ConnectLocal("rates",
		rpcclient.Caller{ListenOn: c.ListenOn, TimeoutMillis: c.TimeoutMillis, MaxBytes: c.MaxBytes},
		rpcclient.Target{Target: c.Peers.Rates.Target, TimeoutMillis: c.Peers.Rates.TimeoutMillis},
	)
	if err != nil {
		return nil, err
	}
	return &ServiceContext{Config: c, Rates: ratesv1.NewRatesServiceClient(conn), conn: conn}, nil
}

func (s *ServiceContext) Ready(ctx context.Context) bool {
	return rpcclient.Ready(ctx, s.conn)
}

func (s *ServiceContext) Close() error {
	return s.conn.Close()
}
