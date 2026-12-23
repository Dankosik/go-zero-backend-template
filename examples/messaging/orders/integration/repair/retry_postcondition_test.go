//go:build integration

package repair_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/messaging/orders/integration"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs/enqueue"
	jobrepair "example.com/backend/internal/platform/jobs/repair"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestPublicationRepairRetryRollsBackFailedPostcondition(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, "../..", "orders", "app,worker")
	s := broker.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	app, err := postgres.NewPool(ctx, "orders", c.Config("orders_app"))
	check(t, err)
	defer app.Close()
	check(t, rehearsal.Save(ctx, app, uuid.NewString()))

	admin, err := pgx.Connect(ctx, c.AdminDSN("orders"))
	check(t, err)
	defer admin.Close(ctx)
	worker, err := postgres.NewWorkerPool(ctx, "orders", c.Config("orders_worker"))
	check(t, err)
	defer worker.Close()

	var jobID int64
	var pub outbox.PublishEventV1
	check(t, admin.QueryRow(ctx, `UPDATE app.river_job
		SET state='discarded', attempt=2, max_attempts=1, finalized_at=now()
		WHERE kind=$1 RETURNING id, args`, outbox.Kind).Scan(&jobID, &pub))

	reader, err := jetstream.Open(ctx, s.Config(broker.Recovery))
	check(t, err)
	evidence, err := repair.Inspect(ctx, reader.JS, pub)
	reader.Conn.Close()
	check(t, err)

	client, err := enqueue.NewInserter()
	check(t, err)

	t.Run("nil_client_fails_closed", func(t *testing.T) {
		tx, err := worker.Begin(ctx)
		check(t, err)
		defer func() { _ = tx.Rollback(ctx) }()

		locked, err := repair.Lock(ctx, tx, jobID)
		check(t, err)

		err = locked.Retry(ctx, nil, evidence)
		if !errors.Is(err, jobrepair.ErrInvalid) || errors.Is(err, repair.ErrIneligible) {
			t.Fatalf("want jobrepair.ErrInvalid distinct from repair.ErrIneligible, got %v", err)
		}
	})

	t.Run("attempt_exceeds_max_attempts_rolls_back_savepoint", func(t *testing.T) {
		tx, err := worker.Begin(ctx)
		check(t, err)
		defer func() { _ = tx.Rollback(ctx) }()

		locked, err := repair.Lock(ctx, tx, jobID)
		check(t, err)

		if err := locked.Retry(ctx, client, evidence); !errors.Is(err, repair.ErrIneligible) {
			t.Fatalf("want repair.ErrIneligible for attempt > max_attempts, got %v", err)
		}

		var unchanged bool
		check(t, tx.QueryRow(ctx, `SELECT state='discarded' AND finalized_at IS NOT NULL AND attempt=2 AND max_attempts=1
			FROM app.river_job WHERE id=$1`, jobID).Scan(&unchanged))
		if !unchanged {
			t.Fatal("failed postcondition left app.river_job mutated inside caller transaction")
		}

		check(t, tx.Commit(ctx))
		check(t, admin.QueryRow(ctx, `SELECT state='discarded' AND finalized_at IS NOT NULL AND attempt=2 AND max_attempts=1
			FROM app.river_job WHERE id=$1`, jobID).Scan(&unchanged))
		if !unchanged {
			t.Fatal("committing caller transaction persisted invalid river_job retry mutation")
		}
	})
}
