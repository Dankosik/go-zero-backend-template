//go:build integration

package handler_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

type draftTrace struct {
	holdCommit    func()
	cancelReceipt context.CancelFunc
	commits       int
	rollbackPID   uint32
	bounded       bool
}

func (d *draftTrace) TraceQueryStart(ctx context.Context, conn *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	switch {
	case strings.EqualFold(q.SQL, "commit"):
		d.commits++
		if d.holdCommit != nil {
			d.holdCommit()
		}
	case strings.EqualFold(q.SQL, "rollback"):
		end, ok := ctx.Deadline()
		d.bounded = ok && ctx.Err() == nil && time.Until(end) <= 100*time.Millisecond
		d.rollbackPID = conn.PgConn().PID()
	}
	return ctx
}

func (d *draftTrace) TraceQueryEnd(_ context.Context, conn *pgx.Conn, q pgx.TraceQueryEndData) {
	if d.cancelReceipt != nil && conn.PgConn().TxStatus() == 'T' && q.CommandTag.Select() && q.CommandTag.RowsAffected() == 1 {
		d.cancelReceipt()
	}
}

func TestOrdersCommitLoss(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../..", "orders", "app,worker")
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	observer, err := pgx.Connect(ctx, cluster.AdminDSN("orders"))
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stopClean := cleanupContext(t)
		defer stopClean()
		_ = observer.Close(cleanCtx)
	})
	client, err := enqueue.NewInserter()
	check(t, err)
	store := func(cfg postgres.Config, trace *draftTrace) repository.Store {
		t.Helper()
		cfg.MaxConns = 1
		base, err := postgres.NewPool(ctx, "orders", cfg)
		check(t, err)
		config := base.Config()
		base.Close()
		config.ConnConfig.Tracer = trace
		pool, err := pgxpool.NewWithConfig(ctx, config)
		check(t, err)
		t.Cleanup(pool.Close)
		check(t, pool.Ping(ctx))
		return repository.Store{Pool: pool, Inserter: client}
	}
	req := repository.Request{
		TenantID: uuid.New().String(), PrincipalID: uuid.New().String(), Key: uuid.New().String(),
		Intent: repository.Intent{ProductID: product, Quantity: 1, AmountMinor: 100, Currency: "USD", OfferRevision: 7},
	}
	gate := cluster.Gate(t, "orders_app")
	first := &draftTrace{holdCommit: gate.Hold}
	writer := store(gate.Config, first)
	writeCtx, cancelWrite := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancelWrite()
		gate.Drop()
		wg.Wait()
	}()
	done := make(chan error, 1)
	var provisional repository.Response
	permit := func() bool { return true }
	wg.Go(func() {
		var failure error
		provisional, failure = writer.Save(writeCtx, req, permit)
		done <- failure
	})
	gate.Wait(t)
	const query = `SELECT response, (SELECT count(*) FROM app.order_draft),
		(SELECT count(*) FROM app.draft_request), (SELECT count(*) FROM app.river_job)
		FROM app.draft_request WHERE idempotency_key=$1`
	var saved repository.Response
	var drafts, receipts, jobs int
	check(t, observer.QueryRow(ctx, query, req.Key).Scan(&saved, &drafts, &receipts, &jobs))
	gate.Drop()
	err = <-done
	if !errors.Is(err, repository.ErrUnknown) || !errors.Is(err, postgres.ErrCommitUnknown) ||
		provisional != (repository.Response{}) || first.commits != 1 || drafts != 1 || receipts != 1 || jobs != 2 {
		t.Fatalf("unexpected result after losing COMMIT reply, commits=%d drafts=%d receipts=%d jobs=%d err=%v",
			first.commits, drafts, receipts, jobs, err)
	}
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	second := &draftTrace{cancelReceipt: cancel}
	reader := store(cluster.Config("orders_app"), second)
	got, err := reader.Save(call, req, permit)
	check(t, err)
	if got != saved || call.Err() != context.Canceled || second.commits != 0 || !second.bounded || reader.Pool.Stat().AcquiredConns() != 0 {
		t.Fatal("canceled receipt replay did not return the original decision and roll back the read transaction")
	}
	var pid uint32
	check(t, reader.Pool.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
	if pid != second.rollbackPID {
		t.Fatal("replay did not return a reusable session")
	}
	var after repository.Response
	check(t, observer.QueryRow(ctx, query, req.Key).Scan(&after, &drafts, &receipts, &jobs))
	if after != saved || drafts != 1 || receipts != 1 || jobs != 2 {
		t.Fatal("replay changed the decision or repeated a write")
	}
}
