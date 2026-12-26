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
	opts := payments.EventsMigrations()
	opts.Config = c.Config("payments_migrator")
	old := opts
	old.Extra = nil
	first, err := fs.ReadFile(opts.Base.FS, "migrations/00001_river.sql")
	check(t, err)
	old.Base = migrate.Input{FS: fstest.MapFS{"00001_river.sql": {Data: first}}}
	_, err = migrate.Run(ctx, old)
	check(t, err)
	db := connectAdmin(t, ctx, c.AdminDSN("payments"))
	reader := pgtest.DiagnosticReader(t, db, "payments_saga.sql")
	workerConfig := c.Config("payments_worker")
	workerConfig.LockTimeoutMillis = 650
	workerConfig.StatementTimeoutMillis = 750
	pool := openWorkerPool(t, "payments", workerConfig)
	client, err := enqueue.NewInserter()
	check(t, err)

	locked, overdue, active := uuid.NewV7().String(), uuid.NewV7().String(), uuid.NewV7().String()
	expiring, processing, deadline := uuid.NewV7().String(), uuid.NewV7().String(), uuid.NewV7().String()
	malformed, late, finalized := uuid.NewV7().String(), uuid.NewV7().String(), uuid.NewV7().String()
	for _, id := range []string{locked, overdue, active, expiring, processing, deadline, malformed, late, finalized} {
		_, err = db.Exec(ctx, `INSERT INTO app.payments
			(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency,
				payment_token, status, dispatch_count, uncertain_since, pay_by)
			VALUES ($1, gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), 100,
				'USD', 'tok_secret', 'uncertain', 1, now() - interval '1 hour',
				CASE WHEN $1 IN ($2::uuid, $3::uuid) THEN now() - interval '5 minutes' ELSE now() + interval '1 hour' END)`, id, locked, overdue)
		check(t, err)
	}
	_, err = db.Exec(ctx, `UPDATE app.payments SET status='pending', dispatch_count=0, uncertain_since=NULL
		WHERE payment_id IN ($1, $2, $3)`, deadline, late, finalized)
	check(t, err)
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
			inserted, err := client.InsertTx(ctx, tx, args, &river.InsertOpts{MaxAttempts: 1})
			if err == nil {
				id = inserted.Job.ID
			}
			return err
		}))
		return id
	}
	t.Run("not_accepted_with_provider_proof_cannot_redispatch", func(t *testing.T) {
		gateway := newStubGateway()
		gateway.statusFn = func(context.Context, string) (payworker.ChargeResult, bool, error) {
			return payworker.ChargeResult{
				Status: payworker.StatusNotAccepted, ProviderName: "stub", ProviderChargeID: "ref_1",
			}, true, nil
		}
		gateway.chargeFn = func(payworker.ChargeRequest) (payworker.ChargeResult, error) {
			return payworker.ChargeResult{}, errors.New("unexpected charge")
		}
		worker := payworker.Worker{Pool: pool, Gateway: gateway, OnSettledTx: payworker.RecordFactTx}
		job := &river.Job[payenqueue.Args]{JobRow: &rivertype.JobRow{ID: 1}, Args: payenqueue.Args{PaymentID: malformed}}
		err := worker.Work(t.Context(), job)
		if !errors.Is(err, payworker.ErrInvalidReply) {
			t.Errorf("malformed status inquiry returned %v, want %v", err, payworker.ErrInvalidReply)
		}
		if charges, statuses := gateway.counts(malformed); charges != 0 || statuses != 1 {
			t.Errorf("malformed status inquiry called Charge=%d Status=%d, want 0/1", charges, statuses)
		}
		var held bool
		check(t, db.QueryRow(t.Context(), `SELECT status='uncertain' AND dispatch_count=1 AND inquiry_count=1
			AND last_error_code IS NOT DISTINCT FROM 'payment_invalid_reply'
			FROM app.payments WHERE payment_id=$1`, malformed).Scan(&held))
		if !held {
			t.Error("malformed status inquiry did not retain the uncertain dispatch")
		}
	})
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
			gateway.statusFn = func(context.Context, string) (payworker.ChargeResult, bool, error) {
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
	charging, respond := make(chan struct{}, 1), make(chan struct{})
	inFlight, finish := make(chan struct{}, 3), make(chan struct{})
	clock := connectAdmin(t, ctx, c.AdminDSN("payments"))
	gw := newStubGateway()
	gw.chargeFn = func(req payworker.ChargeRequest) (payworker.ChargeResult, error) {
		if req.PaymentID == late || req.PaymentID == finalized {
			charging <- struct{}{}
			select {
			case <-respond:
				return payworker.ChargeResult{Status: payworker.StatusProcessing, ProviderName: "stub", ProviderChargeID: "late"}, nil
			case <-ctx.Done():
				return payworker.ChargeResult{}, ctx.Err()
			}
		}
		t.Error("attempted a second charge")
		return payworker.ChargeResult{}, errors.New("unexpected charge")
	}
	gw.statusFn = func(call context.Context, id string) (payworker.ChargeResult, bool, error) {
		_, calls := gw.counts(id)
		if id == late {
			return payworker.ChargeResult{}, false, nil
		}
		if id == locked {
			inFlight <- struct{}{}
			select {
			case <-finish:
			case <-call.Done():
				return payworker.ChargeResult{}, false, call.Err()
			}
		}
		if id == processing {
			switch calls {
			case 1:
				return payworker.ChargeResult{Status: payworker.StatusProcessing, ProviderName: "stub", ProviderChargeID: "ref_processing"}, true, nil
			case 2:
				return payworker.ChargeResult{Status: payworker.StatusNotAccepted}, true, nil
			case 3:
				return payworker.ChargeResult{Status: payworker.StatusProcessing, ProviderName: "stub", ProviderChargeID: "different"}, true, nil
			case 4:
				return payworker.ChargeResult{Status: payworker.StatusDeclined, ProviderName: "stub", ProviderChargeID: "different", DeclineCode: "refused"}, true, nil
			case 5:
				return payworker.ChargeResult{Status: payworker.StatusDeclined, ProviderName: "other", ProviderChargeID: "ref_processing", DeclineCode: "refused"}, true, nil
			}
			return payworker.ChargeResult{Status: payworker.StatusSucceeded, ProviderName: "stub", ProviderChargeID: "ref_processing"}, true, nil
		}
		if id == expiring {
			_, err := clock.Exec(ctx, "UPDATE app.payments SET pay_by=clock_timestamp() WHERE payment_id=$1", id)
			return payworker.ChargeResult{}, false, err
		}
		if id == active && calls == 1 {
			close(stale)
			select {
			case <-release:
			case <-call.Done():
				return payworker.ChargeResult{}, false, call.Err()
			}
			return payworker.ChargeResult{Status: payworker.StatusNotAccepted}, true, nil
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
				res.DeclineCode = ""
			case 4:
				res.ProviderChargeID = ""
			case 5:
				<-call.Done()
				if !errors.Is(call.Err(), context.DeadlineExceeded) {
					t.Errorf("status inquiry ended without a timeout: %v", call.Err())
				}
				return res, true, call.Err()
			case 6:
				return payworker.ChargeResult{Status: payworker.StatusNotAccepted}, true, nil
			}
		}
		return res, true, nil
	}
	registry, err := jobregistry.PaymentWorker(ctx, pool, 3, gw)
	check(t, err)
	done, runErr, stop := startBackground(t, ctx, func(ctx context.Context) error {
		return jobs.Run(ctx, pool, registry)
	})
	await := func(query string, args ...any) {
		t.Helper()
		awaitSQLOrDone(t, ctx, db, done, runErr, 10*time.Second, 25*time.Millisecond, query, args...)
	}
	await(`SELECT EXISTS (SELECT FROM app.river_job WHERE kind='payment_reconcile_v1' AND state='cancelled')`)
	assertReview := func(count int) {
		t.Helper()
		if charges, statuses := gw.counts(overdue); charges != 0 || statuses != count {
			t.Fatalf("review called Charge=%d Status=%d, want 0/%d", charges, statuses, count)
		}
		status := "uncertain"
		if count >= 3 {
			status = "processing"
		}
		var held bool
		check(t, reader.QueryRow(ctx, `SELECT needs_review AND status=$3 AND inquiry_count=$2
			AND overdue_for >= interval '5 minutes' AND fact_event_id IS NULL AND outbox_job_id IS NULL
			AND strpos(to_jsonb(p)::text, 'secret') = 0 FROM diagnostics.payments_saga p WHERE payment_id=$1`,
			overdue, count, status).Scan(&held))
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
	for _, tc := range []struct {
		id, reviewState, status, reference string
	}{
		{late, "cancelled", "processing", "late"},
		{finalized, "completed", "declined", "ref_" + finalized},
	} {
		original := enqueueJob(payenqueue.Args{PaymentID: tc.id})
		select {
		case <-charging:
		case <-time.After(5 * time.Second):
			t.Fatal("charge did not start")
		}
		waitJob(enqueueJob(payworker.ReconcileArgs{PaymentID: tc.id}), tc.reviewState)
		respond <- struct{}{}
		waitJob(original, "discarded")
		var intact bool
		check(t, db.QueryRow(ctx, `SELECT river_job_id=$2 AND dispatch_count=1 AND inquiry_count=1 AND provider_name='stub'
			AND status=$3 AND provider_charge_id=$4 AND (last_error_code IS NOT DISTINCT FROM 'payment_review')=$5
			AND (outcome_event_id IS NULL)=$5 FROM app.payments WHERE payment_id=$1`,
			tc.id, original, tc.status, tc.reference, tc.id == late).Scan(&intact))
		if !intact {
			t.Errorf("late charge reply lost review evidence or overwrote settlement after %s review", tc.reviewState)
		}
	}
	for count := 2; count <= 6; count++ {
		waitJob(enqueueJob(payworker.ReconcileArgs{PaymentID: overdue}), "cancelled")
		assertReview(count)
	}
	_, err = db.Exec(ctx, `ALTER TABLE app.river_job ADD CONSTRAINT refuse_publication
		CHECK (kind <> 'publish_event_v1') NOT VALID`)
	check(t, err)
	waitJob(enqueueJob(payworker.ReconcileArgs{PaymentID: overdue}), "discarded")
	assertReview(7)
	_, err = db.Exec(ctx, "ALTER TABLE app.river_job DROP CONSTRAINT refuse_publication")
	check(t, err)
	waitJob(enqueueJob(payworker.ReconcileArgs{PaymentID: overdue}), "completed")
	assertPayment(t, location, "declined", "")
	waitJob(enqueueJob(payworker.ReconcileArgs{PaymentID: overdue}), "completed")
	if charges, statuses := gw.counts(overdue); charges != 0 || statuses != 8 {
		t.Fatalf("review and replay called Charge=%d Status=%d, want 0/8", charges, statuses)
	}

	var contenders []int64
	for _, args := range []river.JobArgs{
		payenqueue.Args{PaymentID: locked}, payworker.ReconcileArgs{}, payworker.ReconcileArgs{PaymentID: locked},
	} {
		contenders = append(contenders, enqueueJob(args))
		select {
		case <-inFlight:
		case <-time.After(5 * time.Second):
			t.Fatalf("missing concurrent inquiry for %s", args.Kind())
		}
	}
	close(finish)
	for _, job := range contenders {
		waitJob(job, "completed")
	}
	if charges, statuses := gw.counts(locked); charges != 0 || statuses != 3 {
		t.Fatalf("settlement race called Charge=%d Status=%d, want 0/3", charges, statuses)
	}

	retry := enqueueJob(payenqueue.Args{PaymentID: active})
	select {
	case <-stale:
	case <-time.After(10 * time.Second):
		t.Fatal("ordinary retry did not inquire")
	}
	waitJob(enqueueJob(payworker.ReconcileArgs{PaymentID: active}), "completed")
	close(release)
	waitJob(retry, "completed")
	waitJob(enqueueJob(payenqueue.Args{PaymentID: expiring}), "discarded")
	waitJob(enqueueJob(payenqueue.Args{PaymentID: processing}), "discarded")
	waitJob(enqueueJob(payenqueue.Args{PaymentID: processing}), "discarded")
	for i, args := range []river.JobArgs{
		payenqueue.Args{PaymentID: processing},
		payworker.ReconcileArgs{PaymentID: processing},
		payworker.ReconcileArgs{PaymentID: processing},
	} {
		waitJob(enqueueJob(args), "cancelled")
		count := i + 3
		var held bool
		check(t, db.QueryRow(ctx, `SELECT status='processing' AND dispatch_count=1 AND inquiry_count=$2
			AND provider_name='stub' AND provider_charge_id='ref_processing'
			AND last_error_code IS NOT DISTINCT FROM 'payment_review' AND outcome_event_id IS NULL
			AND NOT EXISTS (SELECT FROM app.payment_facts WHERE payment_id=$1)
			FROM app.payments WHERE payment_id=$1`, processing, count).Scan(&held))
		if !held {
			t.Errorf("conflicting inquiry %d lost the payment reference or review", count)
		}
	}
	waitJob(enqueueJob(payworker.ReconcileArgs{PaymentID: processing}), "completed")
	var recovered bool
	check(t, reader.QueryRow(ctx, `SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=6
		AND NOT needs_review AND fact_event_id=outcome_event_id AND outbox_job_id IS NOT NULL
		FROM diagnostics.payments_saga WHERE payment_id=$1`, processing).Scan(&recovered))
	if !recovered {
		t.Fatal("matching provider proof did not settle the processing payment")
	}
	blocker, err := clock.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, blocker) }()
	_, err = blocker.Exec(ctx, "SELECT FROM app.payments WHERE payment_id=$1 FOR UPDATE", deadline)
	check(t, err)
	retry = enqueueJob(payenqueue.Args{PaymentID: deadline})
	await(`SELECT EXISTS (SELECT FROM pg_stat_activity WHERE $1::int = ANY(pg_blocking_pids(pid)))`, clock.PgConn().PID())
	_, err = blocker.Exec(ctx, "UPDATE app.payments SET pay_by=clock_timestamp() WHERE payment_id=$1", deadline)
	check(t, err)
	check(t, blocker.Commit(ctx))
	waitJob(retry, "completed")
	check(t, stop())
	var declined bool
	check(t, db.QueryRow(ctx, `SELECT p.status='declined' AND p.decline_code='expired_before_dispatch'
		AND p.dispatch_count=0 AND p.inquiry_count=0 AND f.evidence_source='pre_send_rejected'
		FROM app.payments p JOIN app.payment_facts f ON f.event_id=p.outcome_event_id
		WHERE p.payment_id=$1`, deadline).Scan(&declined))
	if !declined {
		t.Fatal("dispatch did not recheck the deadline after acquiring the row lock")
	}
	var expired bool
	check(t, reader.QueryRow(ctx, `SELECT status='uncertain' AND overdue_for IS NOT NULL
		AND dispatch_count=1 AND inquiry_count=1 AND fact_event_id IS NULL AND outbox_job_id IS NULL
		FROM diagnostics.payments_saga p
		WHERE p.payment_id=$1`, expiring).Scan(&expired))
	if !expired {
		t.Fatal("an empty lookup at expiry cannot release an already dispatched payment")
	}
	for id, reviews := range map[string]int{overdue: 8, active: 1, locked: 2} {
		var settled bool
		check(t, db.QueryRow(ctx, `SELECT count(*) = 1 AND bool_and(status='declined'
			AND fact_outcome='declined' AND fact_evidence_source='provider_inquiry'
			AND fact_event_id=outcome_event_id AND outbox_job_id IS NOT NULL AND dispatch_count=1
			AND inquiry_count=$2::int + (SELECT count(river_job_id) FROM app.payments WHERE payment_id=$1)
			AND NOT needs_review AND overdue_for IS NULL)
			FROM diagnostics.payments_saga WHERE payment_id=$1`, id, reviews).Scan(&settled))
		if !settled {
			t.Fatalf("expected one confirmed decline and publication for %s", id)
		}
	}
}
