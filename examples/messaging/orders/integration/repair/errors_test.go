//go:build integration

package repair_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/examples/messaging/orders/integration"
	"example.com/backend/examples/messaging/orders/internal/repaircmd"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs/enqueue"
	jobrepair "example.com/backend/internal/platform/jobs/repair"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestPublicationRepairDatabaseErrors(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, "../..", "orders", "app,worker")
	s := broker.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	app, err := postgres.NewPool(ctx, "orders", c.Config("orders_app"))
	check(t, err)
	defer app.Close()
	check(t, rehearsal.Save(ctx, app, uuid.New().String()))
	admin, err := pgx.Connect(ctx, c.AdminDSN("orders"))
	check(t, err)
	defer admin.Close(ctx)
	workerCfg := c.Config("orders_worker")
	worker, err := postgres.NewWorkerPool(ctx, "orders", workerCfg)
	check(t, err)
	defer worker.Close()

	a := repaircmd.Approval{
		ID: uuid.New().String(), State: "discarded", Actor: "dispatch",
		Action: "dispose", Reason: "exhausted", DependentOutcome: "owner accepted missing delivery",
	}
	var pub outbox.PublishEventV1
	check(t, admin.QueryRow(ctx, `UPDATE app.river_job SET state='discarded', finalized_at=now()
		WHERE kind=$1 RETURNING id, args`, outbox.Kind).Scan(&a.JobID, &pub))
	a.EventID = pub.EventID
	reader, err := jetstream.Open(ctx, s.Config(broker.Recovery))
	check(t, err)
	evidence, err := repair.Inspect(ctx, reader.JS, pub)
	reader.Conn.Close()
	check(t, err)
	dir := t.TempDir()
	cfg := repaircmd.Config{Postgres: workerCfg, Operator: a.Actor, ApprovalFile: dir + "/approval.json"}
	raw, err := json.Marshal(cfg)
	check(t, err)
	check(t, os.WriteFile(dir+"/config.json", raw, 0o600))
	preflight := func(t *testing.T, a repaircmd.Approval) error {
		t.Helper()
		raw, err := json.Marshal(a)
		check(t, err)
		check(t, os.WriteFile(cfg.ApprovalFile, raw, 0o600))
		_, err = repaircmd.Run(ctx, dir+"/config.json")
		return err
	}
	requireIneligible := func(t *testing.T, err error) {
		t.Helper()
		if !errors.Is(err, repair.ErrIneligible) {
			t.Fatalf("want ineligible, got %v", err)
		}
	}
	requireSQLState := func(t *testing.T, err error, code string) {
		t.Helper()
		pgErr, ok := errors.AsType[*pgconn.PgError](err)
		if !ok || pgErr.Code != code || errors.Is(err, repair.ErrIneligible) {
			t.Fatalf("want SQLSTATE %s distinct from ineligibility, got %v", code, err)
		}
	}

	t.Run("absent job", func(t *testing.T) {
		missing := a
		missing.JobID++
		requireIneligible(t, preflight(t, missing))
		tx, err := worker.Begin(ctx)
		check(t, err)
		defer func() { check(t, tx.Rollback(ctx)) }()
		requireIneligible(t, repaircmd.Record(ctx, tx, missing, evidence))
	})
	t.Run("malformed job arguments", func(t *testing.T) {
		_, err := admin.Exec(ctx, `UPDATE app.river_job SET args=jsonb_set(args, '{envelope_version}', '"unknown"') WHERE id=$1`, a.JobID)
		check(t, err)
		defer func() {
			_, err := admin.Exec(ctx, "UPDATE app.river_job SET args=$1 WHERE id=$2", pub, a.JobID)
			check(t, err)
		}()
		requireIneligible(t, preflight(t, a))
	})
	t.Run("preflight query failures", func(t *testing.T) {
		for _, table := range []string{"river_job", "draft_request"} {
			t.Run(table, func(t *testing.T) {
				_, err := admin.Exec(ctx, "ALTER TABLE app."+table+" RENAME TO unavailable")
				check(t, err)
				defer func() {
					_, err := admin.Exec(ctx, "ALTER TABLE app.unavailable RENAME TO "+table)
					check(t, err)
				}()
				requireSQLState(t, preflight(t, a), pgerrcode.UndefinedTable)
			})
		}
	})
	t.Run("conflicting job lock", func(t *testing.T) {
		holder, err := admin.Begin(ctx)
		check(t, err)
		defer func() { check(t, holder.Rollback(ctx)) }()
		_, err = holder.Exec(ctx, "SELECT id FROM app.river_job WHERE id=$1 FOR UPDATE", a.JobID)
		check(t, err)
		tx, err := worker.Begin(ctx)
		check(t, err)
		defer func() { check(t, tx.Rollback(ctx)) }()
		requireSQLState(t, repaircmd.Record(ctx, tx, a, evidence), pgerrcode.LockNotAvailable)
	})
	t.Run("disposition query failure", func(t *testing.T) {
		tx, err := admin.Begin(ctx)
		check(t, err)
		defer func() { check(t, tx.Rollback(ctx)) }()
		_, err = tx.Exec(ctx, "ALTER TABLE app.publication_repair RENAME TO unavailable")
		check(t, err)
		requireSQLState(t, repaircmd.Record(ctx, tx, a, evidence), pgerrcode.UndefinedTable)
	})
	for _, action := range []string{"inspect", "dispose"} {
		t.Run(action+" requires inspection", func(t *testing.T) {
			tx, err := worker.Begin(ctx)
			check(t, err)
			defer func() { check(t, tx.Rollback(ctx)) }()
			request := a
			request.Action = action
			reconstructed := repair.Evidence{Created: evidence.Created, First: evidence.First, Last: evidence.Last}
			requireIneligible(t, repaircmd.Record(ctx, tx, request, reconstructed))
		})
	}
	client, err := enqueue.NewInserter()
	check(t, err)
	t.Run("cleared confirmation", func(t *testing.T) {
		tx, err := admin.Begin(ctx)
		check(t, err)
		defer func() { check(t, tx.Rollback(ctx)) }()
		_, err = tx.Exec(ctx, `UPDATE app.river_job SET metadata='{"publication":{"stream":"ORDERS","sequence":1}}' WHERE id=$1`, a.JobID)
		check(t, err)
		locked, err := repair.Lock(ctx, tx, a.JobID)
		check(t, err)
		if !locked.Confirmed {
			t.Fatal("missed prior confirmation")
		}
		locked.Confirmed = false
		requireIneligible(t, locked.Retry(ctx, client, evidence))
	})
	t.Run("retry transaction closed", func(t *testing.T) {
		tx, err := worker.Begin(ctx)
		check(t, err)
		locked, err := repair.Lock(ctx, tx, a.JobID)
		check(t, err)
		check(t, tx.Rollback(ctx))
		err = locked.Retry(ctx, client, evidence)
		if !errors.Is(err, pgx.ErrTxClosed) || errors.Is(err, repair.ErrIneligible) {
			t.Fatalf("want closed transaction distinct from ineligibility, got %v", err)
		}
	})
	t.Run("nil_client_fails_closed", func(t *testing.T) {
		tx, err := worker.Begin(ctx)
		check(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		locked, err := repair.Lock(ctx, tx, a.JobID)
		check(t, err)
		err = locked.Retry(ctx, nil, evidence)
		if !errors.Is(err, jobrepair.ErrInvalid) || errors.Is(err, repair.ErrIneligible) {
			t.Fatalf("want jobrepair.ErrInvalid distinct from repair.ErrIneligible, got %v", err)
		}
	})
	t.Run("attempt_exceeds_max_attempts_rolls_back_savepoint", func(t *testing.T) {
		var origAttempt, origMaxAttempts int
		check(t, admin.QueryRow(ctx, `SELECT attempt, max_attempts FROM app.river_job WHERE id=$1`, a.JobID).Scan(&origAttempt, &origMaxAttempts))
		_, err := admin.Exec(ctx, `UPDATE app.river_job SET attempt=2, max_attempts=1 WHERE id=$1`, a.JobID)
		check(t, err)
		defer func() {
			_, err := admin.Exec(ctx, `UPDATE app.river_job SET attempt=$1, max_attempts=$2 WHERE id=$3`, origAttempt, origMaxAttempts, a.JobID)
			check(t, err)
		}()
		tx, err := worker.Begin(ctx)
		check(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		locked, err := repair.Lock(ctx, tx, a.JobID)
		check(t, err)
		requireIneligible(t, locked.Retry(ctx, client, evidence))
		var unchanged bool
		check(t, tx.QueryRow(ctx, `SELECT state='discarded' AND finalized_at IS NOT NULL AND attempt=2 AND max_attempts=1
			FROM app.river_job WHERE id=$1`, a.JobID).Scan(&unchanged))
		if !unchanged {
			t.Fatal("failed postcondition left app.river_job mutated inside caller transaction")
		}
		check(t, tx.Commit(ctx))
		check(t, admin.QueryRow(ctx, `SELECT state='discarded' AND finalized_at IS NOT NULL AND attempt=2 AND max_attempts=1
			FROM app.river_job WHERE id=$1`, a.JobID).Scan(&unchanged))
		if !unchanged {
			t.Fatal("committing caller transaction persisted invalid river_job retry mutation")
		}
	})
}
