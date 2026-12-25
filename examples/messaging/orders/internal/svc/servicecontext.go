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

func New(parent context.Context, config local.Config, remote local.Peer, db postgres.Config) (*ServiceContext, error) {
	if err := remote.Validate(config); err != nil {
		return nil, err
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, "orders", db)
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			pool.Close()
		}
	}()
	store := repository.Store{Pool: pool, Inserter: client}
	if err := store.CheckReplay(ctx); err != nil {
		return nil, err
	}
	gate, err := pressure.Start(ctx, db, config.MaxConcurrent)
	if err != nil {
		return nil, err
	}
	defer func() {
		if !ok {
			gate.Close()
		}
	}()
	conn, err := rpcclient.ConnectLocal("catalog",
		rpcclient.Caller{ListenOn: config.ListenOn, TimeoutMillis: config.TimeoutMillis, MaxBytes: config.MaxBytes},
		rpcclient.Target{Target: remote.Target, TimeoutMillis: remote.TimeoutMillis},
	)
	if err != nil {
		return nil, err
	}
	ok = true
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
