//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/riverqueue/river"

	"example.com/backend/examples/payments"
	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/events/jobregistry"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
)

type closePeriods struct{}

func (closePeriods) Kind() string { return "test_close_periods_v1" }

func TestPeriodicMaintenanceAcrossPaymentLeaders(t *testing.T) {
	ctx := t.Context()
	c := pgtest.Start(t)
	c.Prepare(t, "payments", "app,worker")
	opts := payments.MigrationOptions()
	opts.Config = c.Config("payments_migrator")
	_, err := migrate.Run(ctx, opts)
	check(t, err)
	db := connectAdmin(t, ctx, c.AdminDSN("payments"))
	pool := openWorkerPool(t, "payments", c.Config("payments_worker"))
	_, err = db.Exec(ctx, `CREATE TABLE app.period_close (period date PRIMARY KEY, job_id bigint NOT NULL);
		GRANT SELECT, INSERT ON app.period_close TO payments_worker`)
	check(t, err)

	schedule := func(r *jobs.Registry) {
		jobs.RegisterPeriodic[closePeriods](r, payenqueue.Queue, time.Second)
	}
	start := func(r *jobs.Registry, ready string) func() error {
		t.Helper()
		done, runErr, stop := startBackground(t, ctx, func(ctx context.Context) error {
			return jobs.Run(ctx, pool, r)
		})
		awaitSQLOrDone(t, ctx, db, done, runErr, 15*time.Second, 25*time.Millisecond, ready)
		return stop
	}

	// With the consumer offline the relay can enqueue a scan but cannot execute it.
	relay := jobregistry.Relay(river.WorkFunc(func(context.Context, *river.Job[outbox.PublishEventV1]) error {
		return nil
	}))
	jobs.RegisterMaintenance[closePeriods](relay)
	schedule(relay)
	_, err = db.Exec(ctx, "REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM payments_worker")
	check(t, err)
	startup, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := jobs.Run(startup, pool, relay); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("periodic leader without insert privileges: %v, want ErrAccess", err)
	}
	_, err = db.Exec(ctx, "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO payments_worker")
	check(t, err)
	stopRelay := start(relay, `SELECT EXISTS (SELECT FROM app.river_leader WHERE expires_at > now())
		AND EXISTS (SELECT FROM app.river_job WHERE kind='payment_reconcile_v1' AND queue='payments' AND attempt=0)
		AND EXISTS (SELECT FROM app.river_job WHERE kind='test_close_periods_v1' AND queue='payments' AND attempt=0)`)
	var first int64
	check(t, db.QueryRow(ctx, `SELECT min(id) FROM app.river_job WHERE kind='test_close_periods_v1'`).Scan(&first))

	worker := jobregistry.PaymentWorker(1, &payworker.Worker{
		Pool: pool, Gateway: payworker.DemoGateway{}, OnSettledTx: payworker.RecordFactTx,
	})
	jobs.Register(worker, payenqueue.Queue, 1, river.WorkFunc(func(ctx context.Context, job *river.Job[closePeriods]) error {
		// Three periods fell due during downtime. The obligation survives missed ticks.
		_, err := pool.Exec(ctx, `INSERT INTO app.period_close
			SELECT date '2025-01-04' - n, $1 FROM generate_series(1, 3) n ON CONFLICT DO NOTHING`, job.ID)
		return err
	}))
	schedule(worker)
	stopWorker := start(worker, `SELECT EXISTS (SELECT FROM app.river_job j CROSS JOIN app.river_leader l
		WHERE j.kind='test_close_periods_v1' AND j.state='completed' AND j.attempt=1 AND j.attempted_by[1] <> l.leader_id)`)
	check(t, stopRelay())
	pgtest.AwaitSQL(t, db, 20*time.Second, 25*time.Millisecond, `SELECT count(*) >= 2
		FROM app.river_job j CROSS JOIN app.river_leader l
		WHERE j.kind='test_close_periods_v1' AND j.state='completed' AND j.created_at >= l.elected_at
			AND j.attempted_by[1]=l.leader_id`)
	check(t, stopWorker())
	stopRestart := start(worker, `SELECT EXISTS (SELECT FROM app.river_job j CROSS JOIN app.river_leader l
		WHERE j.kind='test_close_periods_v1' AND j.state='completed' AND j.created_at >= l.elected_at
			AND j.attempted_by[1]=l.leader_id)`)
	check(t, stopRestart())
	var closed int
	check(t, db.QueryRow(ctx, `SELECT count(*) FROM app.period_close WHERE job_id=$1`, first).Scan(&closed))
	if closed != 3 {
		t.Fatalf("first scan still owns %d closed periods, want 3", closed)
	}
}
