package svc

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"example.com/backend/examples/messaging/orders/internal/logic"
	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/examples/rpc/gen/catalogv1"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

type ServiceContext struct {
	Drafts *logic.Drafts
	conn   *grpc.ClientConn
	pool   *pgxpool.Pool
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
			closeCtx, done := context.WithTimeout(context.WithoutCancel(parent), web.CleanupTimeout)
			defer done()
			_ = postgres.ClosePool(closeCtx, pool)
		}
	}()
	store := repository.Store{Pool: pool, Inserter: client}
	if err := store.CheckReplay(ctx); err != nil {
		return nil, err
	}
	conn, err := rpcclient.ConnectLocal("catalog",
		rpcclient.Caller{ListenOn: config.ListenOn, TimeoutMillis: config.TimeoutMillis, MaxBytes: config.MaxBytes},
		remote,
	)
	if err != nil {
		return nil, err
	}
	ok = true
	return &ServiceContext{conn: conn, pool: pool, Drafts: &logic.Drafts{
		Store:   store,
		Catalog: catalogv1.NewCatalogServiceClient(conn),
	}}, nil
}

func (s *ServiceContext) Ready(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	return s.Drafts.Store.CheckReplay(ctx) == nil
}

func (s *ServiceContext) Close() error {
	err := s.conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), web.CleanupTimeout)
	defer cancel()
	return errors.Join(err, postgres.ClosePool(ctx, s.pool))
}
