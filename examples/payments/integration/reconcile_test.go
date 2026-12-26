//go:build integration

package integration_test

import (
	"context"
	"errors"
	"io/fs"
	"net/http/httptest"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/examples/payments"
	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/examples/payments/internal/app"
	"example.com/backend/examples/payments/internal/svc"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestPaymentsReconciliation(t *testing.T) {
	ctx := t.Context()
	c := pgtest.Start(t)
	c.Prepare(t, "payments", "app,worker")
	opts := payments.MigrationOptions()
	opts.Config = c.Config("payments_migrator")
	old := opts
	first, err := fs.ReadFile(opts.Base.FS, "migrations/00001_river.sql")
	check(t, err)
	old.Base = migrate.Input{FS: fstest.MapFS{"00001_river.sql": {Data: first}}}
	_, err = migrate.Run(ctx, old)
	check(t, err)
	db := connectAdmin(t, ctx, c.AdminDSN("payments"))
	reader := pgtest.DiagnosticReader(t, db, "payments_saga.sql")
	pool := openWorkerPool(t, "payments", c.Config("payments_worker"))
	client, err := enqueue.NewInserter()
	check(t, err)
	sink, err := outcome.NewOnSettledTx()
	check(t, err)

	locked, overdue, active := uuid.NewV7().String(), uuid.NewV7().String(), uuid.NewV7().String()
	expiring := uuid.NewV7().String()
	for _, id := range []string{locked, overdue, active, expiring} {
		_, err = db.Exec(ctx, `INSERT INTO app.payments
			(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency,
				payment_token, status, dispatch_count, uncertain_since, pay_by)
			VALUES ($1, gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), 100,
				'USD', 'tok_secret', 'uncertain', 1, now() - interval '1 hour',
				CASE WHEN $1 IN ($2::uuid, $3::uuid) THEN now() + interval '1 hour' ELSE now() - interval '5 minutes' END)`, id, active, expiring)
		check(t, err)
	}
	service, err := svc.New(openPool(t, "payments", c.Config("payments_app")))
	check(t, err)
	if !errors.Is(service.CheckAccess(ctx), postgres.ErrTarget) {
		t.Fatal("API accepted a database without payment review access")
	}
	var owner svc.Actor
	check(t, db.QueryRow(ctx, "SELECT tenant_id::text, principal_id::text FROM app.payments WHERE payment_id=$1", overdue).Scan(&owner.TenantID, &owner.PrincipalID))
	_, err = migrate.Run(ctx, opts)
	check(t, err)
	check(t, service.CheckAccess(ctx))
	handler, err := app.Mount(local.Config{
		Profile: "local", ListenOn: freePort(t), TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 16,
	}, service, owner)
	check(t, err)
	api := httptest.NewServer(handler)
	defer api.Close()
	location := api.URL + "/v1/payments/" + overdue
	assertPayment(t, location, "processing", "1")
	lock, err := connectAdmin(t, ctx, c.AdminDSN("payments")).Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, lock) }()
	_, err = lock.Exec(ctx, "SELECT FROM app.payments WHERE payment_id=$1 FOR UPDATE", locked)
	check(t, err)

	enqueueJob := func(args river.JobArgs) int64 {
		t.Helper()
		var id int64
		check(t, postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
			inserted, err := client.InsertTx(ctx, tx, args, nil)
			if err == nil {
				id = inserted.Job.ID
			}
			return err
		}))
		return id
	}
	t.Run("inquiry_and_settlement_roll_back_together", func(t *testing.T) {
		gateway := newStubGateway()
		failSink := errors.New("publication unavailable")
		worker := payworker.Worker{
			Pool: pool, Gateway: gateway,
			OnSettledTx: func(context.Context, pgx.Tx, payworker.Outcome) error { return failSink },
		}
		job := &river.Job[payenqueue.Args]{JobRow: &rivertype.JobRow{ID: 1}, Args: payenqueue.Args{PaymentID: active}}
		for _, interrupted := range []bool{false, true} {
			work, cancel := context.WithCancel(t.Context())
			gateway.statusFn = func(string) (payworker.ChargeResult, bool, error) {
				if interrupted {
					cancel()
				}
				return payworker.ChargeResult{Status: payworker.StatusSucceeded, ProviderName: "stub", ProviderChargeID: "ref_1"}, true, nil
			}
			err := worker.Work(work, job)
			cancel()
			if !errors.Is(err, failSink) {
				t.Fatalf("interrupted=%t: confirmed inquiry did not reach settlement: %v", interrupted, err)
			}
			var intact bool
			check(t, db.QueryRow(t.Context(), `SELECT status='uncertain' AND inquiry_count=0 AND river_job_id IS NULL
				FROM app.payments WHERE payment_id=$1`, active).Scan(&intact))
			if !intact {
				t.Fatal("rolled back settlement left a partial inquiry update")
			}
		}
	})

	stale, release := make(chan struct{}), make(chan struct{})
	clock := connectAdmin(t, ctx, c.AdminDSN("payments"))
	gw := newStubGateway()
	gw.chargeFn = func(payworker.ChargeRequest) (payworker.ChargeResult, error) {
		t.Error("attempted a second charge")
		return payworker.ChargeResult{}, errors.New("unexpected charge")
	}
	gw.statusFn = func(id string) (payworker.ChargeResult, bool, error) {
		_, calls := gw.counts(id)
		if id == expiring {
			_, err := clock.Exec(ctx, "UPDATE app.payments SET pay_by=clock_timestamp() WHERE payment_id=$1", id)
			return payworker.ChargeResult{}, false, err
		}
		if id == active && calls == 1 {
			close(stale)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return payworker.ChargeResult{}, false, nil
		}
		res := payworker.ChargeResult{
			ProviderName: "stub", ProviderChargeID: "ref_" + id,
			Status: payworker.StatusDeclined, DeclineCode: "private_provider_canary",
		}
		if id == overdue {
			switch calls {
			case 1:
				return res, true, errors.New("secret outage details")
			case 2:
				return res, false, nil
			case 3:
				res.Status = payworker.StatusProcessing
			case 4:
				res.ProviderChargeID = ""
			}
		}
		return res, true, nil
	}
	done, runErr, stop := startBackground(t, ctx, func(ctx context.Context) error {
		return jobs.Run(ctx, pool, jobregistry.PaymentWorker(2, &payworker.Worker{
			Pool: pool, Gateway: gw, OnSettledTx: sink,
		}))
	})
	await := func(query string, args ...any) {
		t.Helper()
		awaitSQLOrDone(t, ctx, db, done, runErr, 10*time.Second, 25*time.Millisecond, query, args...)
	}
	await(`SELECT EXISTS (SELECT FROM app.river_job WHERE kind='payment_reconcile_v1' AND state='cancelled')`)
	assertReview := func(count int) {
		t.Helper()
		var held bool
		check(t, reader.QueryRow(ctx, `SELECT needs_review AND status='uncertain' AND inquiry_count=$2
			AND overdue_for >= interval '5 minutes' AND fact_event_id IS NULL AND outbox_job_id IS NULL
			AND strpos(to_jsonb(p)::text, 'secret') = 0 FROM diagnostics.payments_saga p WHERE payment_id=$1`,
			overdue, count).Scan(&held))
		if !held {
			t.Fatalf("missing redacted review after inquiry %d", count)
		}
	}
	assertReview(1)
	assertPayment(t, location, "under_review", "")
	waitJob := func(id int64, state string) {
		t.Helper()
		await(`SELECT state::text=$2 FROM app.river_job WHERE id=$1`, id, state)
	}
	waitJob(enqueueJob(payworker.ReconcileArgs{}), "completed")
	assertReview(1)
	check(t, lock.Rollback(ctx))
	for count := 2; count <= 4; count++ {
		waitJob(enqueueJob(payworker.ReconcileArgs{PaymentID: overdue}), "cancelled")
		assertReview(count)
	}
	waitJob(enqueueJob(payworker.ReconcileArgs{PaymentID: overdue}), "completed")
	assertPayment(t, location, "declined", "")
	waitJob(enqueueJob(payworker.ReconcileArgs{PaymentID: overdue}), "completed")

	retry := enqueueJob(payenqueue.Args{PaymentID: active})
	select {
	case <-stale:
	case <-time.After(10 * time.Second):
		t.Fatal("ordinary retry did not inquire")
	}
	waitJob(enqueueJob(payworker.ReconcileArgs{PaymentID: active}), "completed")
	close(release)
	waitJob(retry, "completed")
	waitJob(enqueueJob(payenqueue.Args{PaymentID: expiring}), "completed")
	check(t, stop())
	var expired bool
	check(t, db.QueryRow(ctx, `SELECT p.status='declined' AND p.decline_code='expired_before_dispatch'
		AND p.dispatch_count=1 AND p.inquiry_count=1 AND f.evidence_source='pre_send_rejected'
		FROM app.payments p JOIN app.payment_facts f ON f.event_id=p.outcome_event_id
		WHERE p.payment_id=$1`, expiring).Scan(&expired))
	if !expired {
		t.Fatal("expected a pre-send decline without another dispatch after the deadline")
	}
	for _, id := range []string{overdue, active} {
		var settled bool
		check(t, reader.QueryRow(ctx, `SELECT count(*) = 1 AND bool_and(status='declined'
			AND fact_outcome='declined' AND fact_evidence_source='provider_inquiry'
			AND fact_event_id=outcome_event_id AND outbox_job_id IS NOT NULL AND dispatch_count=1
			AND NOT needs_review AND overdue_for IS NULL) FROM diagnostics.payments_saga WHERE payment_id=$1`, id).Scan(&settled))
		if !settled {
			t.Fatalf("expected one confirmed decline and publication for %s", id)
		}
	}
}
