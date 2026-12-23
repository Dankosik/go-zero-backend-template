package svc

import (
	"context"
	"time"

	"google.golang.org/grpc"

	"example.com/backend/examples/messaging/orders/internal/logic"
	"example.com/backend/examples/messaging/orders/internal/pressure"
	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/examples/rpc/gen/catalogv1"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

type ServiceContext struct {
	Drafts *logic.Drafts
	conn   *grpc.ClientConn
}

func New(config local.Config, remote local.Peer, db postgres.Config) (*ServiceContext, error) {
	ctx, cancel := local.Startup(3 * time.Second)
	defer cancel()
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	pool, err := postgres.NewPool(ctx, "orders", db)
	if err != nil {
		return nil, err
	}
	store := repository.Store{Pool: pool, Inserter: client}
	if err := store.CheckReplay(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	gate, err := pressure.Start(ctx, db, config.MaxConcurrent)
	if err != nil {
		pool.Close()
		return nil, err
	}
	if err := remote.Validate(config); err != nil {
		gate.Close()
		pool.Close()
		return nil, err
	}
	conn, err := rpcclient.ConnectLocal("catalog",
		rpcclient.Caller{ListenOn: config.ListenOn, TimeoutMillis: config.TimeoutMillis, MaxBytes: config.MaxBytes},
		rpcclient.Target{Target: remote.Target, TimeoutMillis: remote.TimeoutMillis},
	)
	if err != nil {
		gate.Close()
		pool.Close()
		return nil, err
	}
	return &ServiceContext{conn: conn, Drafts: &logic.Drafts{
		Store: store,
		Gate:  gate, Catalog: catalogv1.NewCatalogServiceClient(conn),
	}}, nil
}

func (s *ServiceContext) Ready(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	return s.Drafts.Store.CheckReplay(ctx) == nil
}

func (s *ServiceContext) Close() error {
	s.Drafts.Gate.Close()
	s.Drafts.Store.Pool.Close()
	return s.conn.Close()
}
