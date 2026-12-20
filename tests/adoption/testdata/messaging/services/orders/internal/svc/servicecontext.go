package svc

import (
	"context"
	"time"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/adoption/testdata/messaging/internal/gen/catalogv1"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/logic"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/pressure"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/repository"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
)

type ServiceContext struct {
	Drafts *logic.Drafts
	conn   *grpc.ClientConn
}

func New(config local.Config, remote local.Peer, db postgres.Config) (*ServiceContext, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	pool, err := postgres.NewPool(ctx, "orders", db)
	if err != nil {
		return nil, err
	}
	if err := checkReplay(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	gate, err := pressure.Start(ctx, db, config.MaxConcurrent)
	if err != nil {
		pool.Close()
		return nil, err
	}
	conn, err := peer.Connect(config, remote)
	if err != nil {
		gate.Close()
		pool.Close()
		return nil, err
	}
	return &ServiceContext{conn: conn, Drafts: &logic.Drafts{
		Store: repository.Store{Pool: pool, Inserter: client},
		Gate:  gate, Catalog: catalogv1.NewCatalogServiceClient(conn),
	}}, nil
}

func (s *ServiceContext) Ready(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	return checkReplay(ctx, s.Drafts.Store.Pool) == nil
}

func checkReplay(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `SELECT comparison_version, intent, response_version, http_status, response,
        tenant_id, principal_id, operation, idempotency_key FROM app.draft_request WHERE false`)
	return err
}

func (s *ServiceContext) Close() error {
	s.Drafts.Gate.Close()
	s.Drafts.Store.Pool.Close()
	return s.conn.Close()
}
