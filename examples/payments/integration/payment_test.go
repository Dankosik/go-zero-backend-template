//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments"
	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/examples/payments/internal/api"
	"example.com/backend/examples/payments/internal/app"
	"example.com/backend/examples/payments/internal/svc"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

type stubGateway struct {
	mu          sync.Mutex
	chargeFn    func(payworker.ChargeRequest) (payworker.ChargeResult, error)
	statusFn    func(context.Context, string) (payworker.ChargeResult, bool, error)
	chargeCalls map[string]int
	statusCalls map[string]int
}

func newStubGateway() *stubGateway {
	return &stubGateway{
		chargeCalls: make(map[string]int),
		statusCalls: make(map[string]int),
	}
}

func (g *stubGateway) Charge(_ context.Context, req payworker.ChargeRequest) (payworker.ChargeResult, error) {
	g.mu.Lock()
	g.chargeCalls[req.PaymentID]++
	fn := g.chargeFn
	g.mu.Unlock()
	return fn(req)
}

func (g *stubGateway) Status(ctx context.Context, key string) (payworker.ChargeResult, bool, error) {
	g.mu.Lock()
	g.statusCalls[key]++
	fn := g.statusFn
	g.mu.Unlock()
	return fn(ctx, key)
}

func (g *stubGateway) counts(key string) (charges, statuses int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.chargeCalls[key], g.statusCalls[key]
}

func TestPaymentsInquiryBeforeRetryAndIdempotency(t *testing.T) {
	ctx := t.Context()
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "payments", "app,worker")

	migrationOpts := payments.EventsMigrations()
	migrationOpts.Config = cluster.Config("payments_migrator")
	_, err := migrate.Run(ctx, migrationOpts)
	check(t, err)

	admin := connectAdmin(t, ctx, cluster.AdminDSN("payments"))
	appPool := openPool(t, "payments", cluster.Config("payments_app"))
	workerPool := openWorkerPool(t, "payments", cluster.Config("payments_worker"))

	service, err := svc.New(appPool)
	check(t, err)
	actor := svc.Actor{TenantID: uuid.NewV7().String(), PrincipalID: uuid.NewV7().String()}
	addr := freePort(t)
	srv, err := app.Mount(local.Config{
		Profile:       "local",
		ListenOn:      addr,
		TimeoutMillis: 2000,
		MaxBytes:      4096,
		MaxConcurrent: 16,
	}, service, actor)
	check(t, err)
	_, _, stopAPI := startBackground(t, ctx, srv.Serve)
	baseURL := "http://" + addr
	waitReady(t, baseURL)

	t.Run("rollback_removes_payment_and_job", func(t *testing.T) {
		ctx := t.Context()
		tx, err := appPool.Begin(ctx)
		check(t, err)
		defer func() { _ = postgres.Rollback(ctx, tx) }()
		id, err := payenqueue.StartTx(ctx, tx, service.Inserter, payenqueue.Spec{
			TenantID: actor.TenantID, PrincipalID: actor.PrincipalID,
			ReservationID: uuid.NewV7().String(), OrderID: uuid.NewV7().String(),
			AmountMinor: 2500, Currency: "USD", PayBy: time.Now().Add(time.Hour),
		})
		check(t, err)
		check(t, tx.Rollback(ctx))
		var absent bool
		check(t, admin.QueryRow(ctx, `SELECT NOT EXISTS (SELECT FROM app.payments WHERE payment_id=$1)
			AND NOT EXISTS (SELECT FROM app.river_job WHERE args->>'payment_id'=$1::uuid::text)`, id).Scan(&absent))
		if !absent {
			t.Fatal("rolled-back payment or job persisted")
		}
	})

	resID := uuid.NewV7().String()
	orderID := uuid.NewV7().String()
	idemKey := uuid.NewV7().String()
	payload := map[string]any{
		"reservation_id": resID,
		"order_id":       orderID,
		"amount_minor":   2500,
		"currency":       "USD",
		"payment_token":  "tok_lost_reply_succeeded",
	}
	_, err = admin.Exec(ctx, "ALTER TABLE app.payments ADD CONSTRAINT private_failure CHECK (false) NOT VALID")
	check(t, err)
	failed, problemBody, location := postPayment(t, baseURL, idemKey, payload)
	var problem struct {
		Code string `json:"code"`
	}
	check(t, json.Unmarshal(problemBody, &problem))
	if failed != http.StatusInternalServerError || problem.Code != "internal" || location != "" || bytes.Contains(problemBody, []byte("private_failure")) {
		t.Fatalf("unexpected payment failure HTTP %d %s location %q", failed, problemBody, location)
	}
	_, err = admin.Exec(ctx, "ALTER TABLE app.payments DROP CONSTRAINT private_failure")
	check(t, err)
	lost := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		srv.ServeHTTP(httptest.NewRecorder(), r)
		panic(http.ErrAbortHandler)
	}))
	defer lost.Close()
	raw, err := json.Marshal(payload)
	check(t, err)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, lost.URL+"/v1/payments", bytes.NewReader(raw))
	check(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", `"`+idemKey+`"`)
	if resp, err := lost.Client().Do(req); err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected a lost acceptance")
	}
	var originalID string
	check(t, admin.QueryRow(ctx, "SELECT payment_id::text FROM app.payments WHERE reservation_id=$1", resID).Scan(&originalID))
	st, body, location := postPayment(t, baseURL, idemKey, payload)
	if st != http.StatusAccepted {
		t.Fatalf("POST /v1/payments = %d %s, want 202", st, body)
	}
	var accepted api.AcceptedPayment
	check(t, json.Unmarshal(body, &accepted, json.RejectUnknownMembers(true)))
	if accepted.PaymentID != originalID || !accepted.Status.Valid() || accepted.Status != "pending" || location != "/v1/payments/"+originalID ||
		accepted.ReservationID != resID || accepted.OrderID == nil || *accepted.OrderID != orderID {
		t.Fatalf("recovered acceptance = %+v Location=%q", accepted, location)
	}
	assertPayment(t, baseURL+location, "pending", "1")
	reader := pgtest.DiagnosticReader(t, admin, "payments_saga.sql")
	var jobID int64
	var state string
	check(t, admin.QueryRow(ctx, `SELECT id, state::text FROM app.river_job
		WHERE queue='payments' AND kind='payment_settle_v1' AND args->>'payment_id'=$1`,
		accepted.PaymentID).Scan(&jobID, &state))
	t.Run("queued_before_worker_startup", func(t *testing.T) {
		ctx := t.Context()
		_, err := admin.Exec(ctx, `INSERT INTO app.river_job (kind,queue,args,max_attempts,metadata) VALUES
			('payment_settle_v1','other',jsonb_build_object('payment_id',$1::text),1,'{"decoy":true}'),
			('other','payments',jsonb_build_object('payment_id',$1::text),1,'{"decoy":true}'),
			('payment_settle_v1','payments',jsonb_build_object('payment_id',$2::text,'order_id',$1::text),1,'{"decoy":true}')`,
			accepted.PaymentID, orderID)
		check(t, err)
		var visible bool
		check(t, reader.QueryRow(ctx, `SELECT count(*)=1 AND bool_and(status='pending' AND payment_job_id=$2
			AND payment_job_state=$3 AND payment_job_attempt=0
			AND strpos(to_jsonb(p)::text, $4)=0
			AND NOT (to_jsonb(p) ?| ARRAY['payment_token','args','metadata','errors'])) IS TRUE
			FROM diagnostics.payments_saga p WHERE payment_id=$1`,
			accepted.PaymentID, jobID, state, payload["payment_token"]).Scan(&visible))
		_, err = admin.Exec(ctx, `DELETE FROM app.river_job WHERE metadata @> '{"decoy":true}'`)
		check(t, err)
		if !visible {
			t.Fatal("expected redacted pending payment with its queued job before worker startup")
		}
	})

	mismatch := map[string]any{
		"reservation_id": resID,
		"order_id":       orderID,
		"amount_minor":   9999,
		"currency":       "USD",
		"payment_token":  "tok_lost_reply_succeeded",
	}
	if stMismatch, _, _ := postPayment(t, baseURL, idemKey, mismatch); stMismatch != http.StatusUnprocessableEntity {
		t.Fatalf("mismatch status = %d, want 422", stMismatch)
	}
	if stDup, _, _ := postPayment(t, baseURL, uuid.NewV7().String(), payload); stDup != http.StatusConflict {
		t.Fatalf("duplicate reservation status = %d, want 409", stDup)
	}

	gw := newStubGateway()
	settledAtGW := map[string]payworker.ChargeResult{}
	var gwMu sync.Mutex
	gw.chargeFn = func(req payworker.ChargeRequest) (payworker.ChargeResult, error) {
		gwMu.Lock()
		defer gwMu.Unlock()
		switch req.PaymentToken {
		case "tok_lost_reply_succeeded", "tok_outbox_failure":
			settledAtGW[req.PaymentID] = payworker.ChargeResult{
				Status:           payworker.StatusSucceeded,
				ProviderName:     "stubpay",
				ProviderChargeID: "chg_lost_" + req.PaymentID[:8],
			}
			if req.PaymentToken == "tok_outbox_failure" {
				return settledAtGW[req.PaymentID], nil
			}
			return payworker.ChargeResult{}, errors.New("connection reset after charge committed")
		case "tok_lost_before_provider":
			if charges, _ := gw.counts(req.PaymentID); charges == 1 {
				settledAtGW[req.PaymentID] = payworker.ChargeResult{Status: payworker.StatusNotAccepted}
				return payworker.ChargeResult{}, errors.New("dial reset before reaching provider")
			}
			return payworker.ChargeResult{
				Status:           payworker.StatusSucceeded,
				ProviderName:     "stubpay",
				ProviderChargeID: "chg_retry_" + req.PaymentID[:8],
			}, nil
		default:
			return payworker.ChargeResult{
				Status:           payworker.StatusProcessing,
				ProviderName:     "stubpay",
				ProviderChargeID: "chg_proc_" + req.PaymentID[:8],
			}, nil
		}
	}
	gw.statusFn = func(_ context.Context, key string) (payworker.ChargeResult, bool, error) {
		gwMu.Lock()
		defer gwMu.Unlock()
		if res, ok := settledAtGW[key]; ok {
			return res, true, nil
		}
		return payworker.ChargeResult{}, false, nil
	}

	r, err := jobregistry.PaymentWorker(ctx, workerPool, 2, gw)
	check(t, err)
	done, runErr, stopWorker := startBackground(t, ctx, func(runCtx context.Context) error {
		return jobs.Run(runCtx, workerPool, r)
	})

	awaitSQLOrDone(t, ctx, reader, done, runErr, 20*time.Second, 25*time.Millisecond,
		`SELECT status='uncertain' AND dispatch_count=1 AND uncertain_since IS NOT NULL
			AND payment_job_id=$2 AND payment_job_attempt=1 AND payment_job_state IN ('retryable','available')
		 FROM diagnostics.payments_saga WHERE payment_id=$1`, accepted.PaymentID, jobID)
	assertPayment(t, baseURL+location, "processing", "1")
	_, err = admin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE queue='payments' AND args->>'payment_id'=$1`, accepted.PaymentID)
	check(t, err)

	awaitSQLOrDone(t, ctx, admin, done, runErr, 20*time.Second, 25*time.Millisecond,
		`SELECT status='succeeded' AND evidence_source='provider_inquiry' AND inquiry_count=1 AND dispatch_count=1
			AND payment_token IS NULL
			AND EXISTS (SELECT 1 FROM app.payment_facts f WHERE f.payment_id=app.payments.payment_id AND f.outcome='succeeded')
			AND EXISTS (SELECT 1 FROM app.river_job j WHERE j.queue='publish' AND j.kind='publish_event_v1' AND j.args->>'event_id'=app.payments.outcome_event_id::text)
		 FROM app.payments WHERE payment_id=$1`, accepted.PaymentID)
	awaitSQLOrDone(t, ctx, reader, done, runErr, 20*time.Second, 25*time.Millisecond,
		`SELECT status='succeeded' AND payment_job_id=$2 AND payment_job_attempt=2 AND payment_job_state='completed'
		 FROM diagnostics.payments_saga WHERE payment_id=$1`, accepted.PaymentID, jobID)
	charges, statuses := gw.counts(accepted.PaymentID)
	stReplay, bodyReplay, replayLocation := postPayment(t, baseURL, idemKey, payload)
	if stReplay != http.StatusAccepted || !bytes.Equal(bodyReplay, body) || location != replayLocation {
		t.Fatalf("late replay = %d %s Location=%q", stReplay, bodyReplay, replayLocation)
	}
	assertPayment(t, baseURL+replayLocation, "succeeded", "")
	if charges != 1 || statuses != 1 {
		t.Fatalf("lost-reply payment called Charge=%d Status=%d, want 1/1 (no double charge)", charges, statuses)
	}

	st2, body2, _ := postPayment(t, baseURL, uuid.NewV7().String(), map[string]any{
		"reservation_id": uuid.NewV7().String(),
		"order_id":       uuid.NewV7().String(),
		"amount_minor":   1800,
		"currency":       "USD",
		"payment_token":  "tok_lost_before_provider",
	})
	if st2 != http.StatusAccepted {
		t.Fatalf("second POST = %d %s", st2, body2)
	}
	var p2 svc.AcceptedPayment
	check(t, json.Unmarshal(body2, &p2))
	awaitSQLOrDone(t, ctx, admin, done, runErr, 20*time.Second, 25*time.Millisecond,
		`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, p2.PaymentID)
	_, err = admin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE queue='payments' AND args->>'payment_id'=$1`, p2.PaymentID)
	check(t, err)
	awaitSQLOrDone(t, ctx, admin, done, runErr, 20*time.Second, 25*time.Millisecond,
		`SELECT status='succeeded' AND evidence_source='provider_direct' AND dispatch_count=2 AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, p2.PaymentID)
	charges2, statuses2 := gw.counts(p2.PaymentID)
	if charges2 != 2 || statuses2 != 1 {
		t.Fatalf("pre-provider failure called Charge=%d Status=%d, want 2/1", charges2, statuses2)
	}

	inserter, err := jobenqueue.NewInserter()
	check(t, err)
	for _, tc := range []struct {
		name        string
		payByOffset time.Duration
		declineCode string
	}{
		{"expired_with_missing_token", -time.Hour, "expired_before_dispatch"},
		{"missing_token_before_expiry", time.Hour, "payment_token_missing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			paymentID := uuid.NewV7().String()
			check(t, postgres.Transact(ctx, appPool, func(tx pgx.Tx) error {
				_, err := payenqueue.StartTx(ctx, tx, inserter, payenqueue.Spec{
					PaymentID:     paymentID,
					TenantID:      actor.TenantID,
					PrincipalID:   actor.PrincipalID,
					ReservationID: uuid.NewV7().String(),
					OrderID:       uuid.NewV7().String(),
					AmountMinor:   1800,
					Currency:      "USD",
					PayBy:         time.Now().Add(tc.payByOffset),
				})
				return err
			}))

			awaitSQLOrDone(t, ctx, admin, done, runErr, 20*time.Second, 25*time.Millisecond,
				`SELECT p.status='declined' AND p.evidence_source='pre_send_rejected' AND p.decline_code=$2
					AND p.dispatch_count=0 AND p.inquiry_count=0
					AND p.provider_name IS NULL AND p.provider_charge_id IS NULL
					AND f.outcome='declined' AND f.evidence_source='pre_send_rejected' AND f.decline_code=$2
					AND f.provider_name IS NULL AND f.provider_charge_id IS NULL
					AND j.state='completed'
				  FROM app.payments p
				  JOIN app.payment_facts f ON f.event_id=p.outcome_event_id
				  JOIN app.river_job j ON j.id=p.river_job_id
				  WHERE p.payment_id=$1`, paymentID, tc.declineCode)
			if charges, statuses := gw.counts(paymentID); charges != 0 || statuses != 0 {
				t.Fatalf("pre-send decline called Charge=%d Status=%d, want 0/0", charges, statuses)
			}
		})
	}

	t.Run("publication_failure_rolls_back_settlement", func(t *testing.T) {
		ctx := t.Context()
		_, err := admin.Exec(ctx, `ALTER TABLE app.river_job ADD CONSTRAINT refuse_publication
			CHECK (kind <> 'publish_event_v1') NOT VALID`)
		check(t, err)
		status, body, _ := postPayment(t, baseURL, uuid.NewV7().String(), map[string]any{
			"reservation_id": uuid.NewV7().String(), "order_id": uuid.NewV7().String(),
			"amount_minor": 2500, "currency": "USD", "payment_token": "tok_outbox_failure",
		})
		if status != http.StatusAccepted {
			t.Fatalf("acceptance before publication failure returned %d", status)
		}
		var payment api.AcceptedPayment
		check(t, json.Unmarshal(body, &payment))
		awaitSQLOrDone(t, ctx, reader, done, runErr, 15*time.Second, 25*time.Millisecond,
			`SELECT status='uncertain' AND dispatch_count=1 AND payment_job_state='retryable'
				AND outcome_event_id IS NULL AND fact_event_id IS NULL AND outbox_job_id IS NULL
				FROM diagnostics.payments_saga WHERE payment_id=$1`, payment.PaymentID)
		_, err = admin.Exec(ctx, "ALTER TABLE app.river_job DROP CONSTRAINT refuse_publication")
		check(t, err)
		_, err = admin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now()
			WHERE kind='payment_settle_v1' AND args->>'payment_id'=$1`, payment.PaymentID)
		check(t, err)
		awaitSQLOrDone(t, ctx, reader, done, runErr, 15*time.Second, 25*time.Millisecond,
			`SELECT status='succeeded' AND payment_job_state='completed' AND fact_event_id=outcome_event_id
				AND outbox_job_id IS NOT NULL FROM diagnostics.payments_saga WHERE payment_id=$1`, payment.PaymentID)
		if charges, statuses := gw.counts(payment.PaymentID); charges != 1 || statuses < 1 {
			t.Fatalf("publication recovery called Charge=%d Status=%d", charges, statuses)
		}
	})
	check(t, stopWorker())
	t.Run("dispatch_deadline", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			value any
			want  time.Duration
		}{
			{"omitted", nil, 15 * time.Minute},
			{"null", nil, 15 * time.Minute},
			{"zero", 0, 15 * time.Minute},
			{"explicit", 120, 2 * time.Minute},
		} {
			reservation := uuid.NewV7().String()
			request := map[string]any{
				"reservation_id": reservation, "order_id": uuid.NewV7().String(),
				"amount_minor": 2500, "currency": "USD", "payment_token": "tok_deadline",
			}
			if tc.name != "omitted" {
				request["pay_by_seconds"] = tc.value
			}
			before := time.Now().Truncate(time.Microsecond)
			status, _, _ := postPayment(t, baseURL, uuid.NewV7().String(), request)
			after := time.Now()
			if status != http.StatusAccepted {
				t.Fatalf("%s dispatch deadline returned %d", tc.name, status)
			}
			var deadline time.Time
			check(t, admin.QueryRow(t.Context(), "SELECT pay_by FROM app.payments WHERE reservation_id=$1", reservation).Scan(&deadline))
			if deadline.Before(before.Add(tc.want)) || deadline.After(after.Add(tc.want)) {
				t.Fatalf("%s dispatch deadline %v outside [%v, %v]", tc.name, deadline, before.Add(tc.want), after.Add(tc.want))
			}
		}
	})
	for _, owner := range []svc.Actor{
		{TenantID: actor.TenantID, PrincipalID: uuid.New().String()},
		{TenantID: uuid.New().String(), PrincipalID: actor.PrincipalID},
	} {
		_, err = admin.Exec(ctx, "UPDATE app.payments SET tenant_id=$2, principal_id=$3 WHERE payment_id=$1",
			originalID, owner.TenantID, owner.PrincipalID)
		check(t, err)
		if status, _ := getPayment(t, baseURL, originalID); status != http.StatusNotFound {
			t.Fatalf("read after ownership change = %d, want 404", status)
		}
		status, raw, loc := postPayment(t, baseURL, idemKey, mismatch)
		var denied api.Problem
		check(t, json.Unmarshal(raw, &denied, json.RejectUnknownMembers(true)))
		if status != http.StatusForbidden || denied.Code != "forbidden" || loc != "" || bytes.Contains(raw, []byte(originalID)) {
			t.Fatalf("unauthorized replay exposed result or mismatch: %d %s", status, raw)
		}
	}
	_, err = admin.Exec(ctx, "UPDATE app.payments SET tenant_id=$2, principal_id=$3 WHERE payment_id=$1",
		originalID, actor.TenantID, actor.PrincipalID)
	check(t, err)
	check(t, stopAPI())

	t.Run("pruned_job_is_not_replaced_by_reenqueue", func(t *testing.T) {
		ctx := t.Context()
		_, err := admin.Exec(ctx, `WITH pruned AS (
			DELETE FROM app.river_job WHERE id=$1 RETURNING kind, queue, args, max_attempts
		) INSERT INTO app.river_job (kind, queue, args, max_attempts)
			SELECT kind, queue, args, max_attempts FROM pruned`, jobID)
		check(t, err)
		var missing bool
		check(t, reader.QueryRow(ctx, `SELECT status='succeeded' AND fact_outcome='succeeded'
			AND payment_job_id IS NULL AND payment_job_state IS NULL AND payment_job_attempt IS NULL
			FROM diagnostics.payments_saga WHERE payment_id=$1`, accepted.PaymentID).Scan(&missing))
		if !missing {
			t.Fatal("pruning must preserve the outcome without attributing another job to it")
		}
	})
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func connectAdmin(t testing.TB, ctx context.Context, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	check(t, err)
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = conn.Close(c)
	})
	return conn
}

func openPool(t testing.TB, owner string, cfg postgres.Config) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, owner, cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func openWorkerPool(t testing.TB, owner string, cfg postgres.Config) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, owner, cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func startBackground(t testing.TB, parent context.Context, fn func(context.Context) error) (<-chan struct{}, func() error, func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = fn(ctx)
	}()
	var once sync.Once
	stop := func() error {
		once.Do(cancel)
		<-done
		if errors.Is(runErr, context.Canceled) {
			return nil
		}
		return runErr
	}
	t.Cleanup(func() { _ = stop() })
	return done, func() error { <-done; return runErr }, stop
}

func awaitSQLOrDone(t testing.TB, ctx context.Context, conn *pgx.Conn, done <-chan struct{}, waitErr func() error,
	timeout, interval time.Duration, query string, args ...any,
) {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	notYet := errors.New("condition not yet met")
	_, err := backoff.Retry(waitCtx, func() (struct{}, error) {
		select {
		case <-done:
			if err := waitErr(); err != nil {
				return struct{}{}, backoff.Permanent(fmt.Errorf("background process exited early: %w", err))
			}
			return struct{}{}, backoff.Permanent(errors.New("background process exited early"))
		default:
		}
		var ok bool
		if err := conn.QueryRow(waitCtx, query, args...).Scan(&ok); err != nil {
			return struct{}{}, err
		}
		if !ok {
			return struct{}{}, notYet
		}
		return struct{}{}, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(interval)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("awaitSQL(%s): %v", query, err)
	}
}

func freePort(t testing.TB) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	addr := ln.Addr().String()
	check(t, ln.Close())
	return addr
}

func waitReady(t testing.TB, baseURL string) {
	t.Helper()
	waitReadyProc(t, baseURL, nil)
}

func waitReadyProc(t testing.TB, baseURL string, proc *probe.Process) {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		if proc != nil {
			select {
			case <-proc.Done():
				return struct{}{}, backoff.Permanent(fmt.Errorf("process exited before ready: %w\n%s", proc.Wait(), proc.Output()))
			default:
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/readyz", http.NoBody)
		if err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			return struct{}{}, err
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return struct{}{}, fmt.Errorf("readyz=%d", resp.StatusCode)
		}
		return struct{}{}, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	check(t, err)
}

func postPayment(t testing.TB, baseURL, idemKey string, payload map[string]any) (int, []byte, string) {
	t.Helper()
	raw, err := json.Marshal(payload)
	check(t, err)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, baseURL+"/v1/payments", bytes.NewReader(raw))
	check(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", `"`+idemKey+`"`)
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	check(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	check(t, err)
	if resp.StatusCode == http.StatusAccepted && resp.Header.Get("Retry-After") != "1" {
		t.Fatal("missing initial poll delay")
	}
	return resp.StatusCode, body, resp.Header.Get("Location")
}

func assertPayment(t testing.TB, url, status, delay string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
	check(t, err)
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	check(t, err)
	defer func() { _ = resp.Body.Close() }()
	var view api.Payment
	body, err := io.ReadAll(resp.Body)
	check(t, err)
	if bytes.Contains(body, []byte("private_provider_canary")) || bytes.Contains(body, []byte("payment_review")) {
		t.Fatal("payment exposed private settlement details")
	}
	check(t, json.Unmarshal(body, &view, json.RejectUnknownMembers(true)))
	final := status == "succeeded" || status == "declined"
	if resp.StatusCode != http.StatusOK || !view.Status.Valid() || string(view.Status) != status || resp.Header.Get("Retry-After") != delay ||
		view.PaymentID == "" || req.URL.Path != "/v1/payments/"+view.PaymentID ||
		view.CreatedAt.IsZero() || view.AmountMinor <= 0 || view.OrderID == "" || view.ReservationID == "" || view.Currency == "" ||
		(view.FinalizedAt != nil) != final || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("payment = %d %+v headers=%v, want %s delay=%q", resp.StatusCode, view, resp.Header, status, delay)
	}
}

func getPayment(t testing.TB, baseURL, paymentID string) (int, svc.PaymentView) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/v1/payments/"+paymentID, http.NoBody)
	check(t, err)
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	check(t, err)
	defer func() { _ = resp.Body.Close() }()
	var view svc.PaymentView
	if resp.StatusCode == http.StatusOK {
		check(t, json.UnmarshalRead(resp.Body, &view))
	}
	return resp.StatusCode, view
}
