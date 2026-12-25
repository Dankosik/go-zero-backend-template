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
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/examples/payments/internal/app"
	"example.com/backend/examples/payments/internal/svc"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

type stubGateway struct {
	mu          sync.Mutex
	chargeFn    func(payworker.ChargeRequest) (payworker.ChargeResult, error)
	statusFn    func(string) (payworker.ChargeResult, bool, error)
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

func (g *stubGateway) Status(_ context.Context, key string) (payworker.ChargeResult, bool, error) {
	g.mu.Lock()
	g.statusCalls[key]++
	fn := g.statusFn
	g.mu.Unlock()
	return fn(key)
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

	_, err := migrate.Run(ctx, migrate.Options{
		Owner:  "payments",
		Roles:  []string{"app", "worker"},
		River:  jobsmigrate.Apply,
		Base:   migrate.Input{FS: payments.MigrationsFS, VerifySQL: payments.VerifySQL},
		Config: cluster.Config("payments_migrator"),
	})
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

	// 1. API idempotency replay, payload mismatch, and duplicate reservation conflict.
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
	st, body, _ := postPayment(t, baseURL, idemKey, payload)
	if st != http.StatusAccepted {
		t.Fatalf("POST /v1/payments = %d %s, want 202", st, body)
	}
	var accepted svc.AcceptedPayment
	check(t, json.Unmarshal(body, &accepted))

	stReplay, bodyReplay, _ := postPayment(t, baseURL, idemKey, payload)
	if stReplay != http.StatusAccepted || !bytes.Equal(bodyReplay, body) {
		t.Fatalf("idempotent replay = %d %s, want 202 %s", stReplay, bodyReplay, body)
	}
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

	// 2. Inquiry-before-retry: Charge succeeds at provider but drops reply; retry calls Status BEFORE Charge.
	gw := newStubGateway()
	settledAtGW := map[string]payworker.ChargeResult{}
	var gwMu sync.Mutex
	gw.chargeFn = func(req payworker.ChargeRequest) (payworker.ChargeResult, error) {
		gwMu.Lock()
		defer gwMu.Unlock()
		switch req.PaymentToken {
		case "tok_lost_reply_succeeded":
			settledAtGW[req.PaymentID] = payworker.ChargeResult{
				Status:           payworker.StatusSucceeded,
				ProviderName:     "stubpay",
				ProviderChargeID: "chg_lost_" + req.PaymentID[:8],
			}
			return payworker.ChargeResult{}, errors.New("connection reset after charge committed")
		case "tok_lost_before_provider":
			if gw.chargeCalls[req.PaymentID] == 1 {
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
	gw.statusFn = func(key string) (payworker.ChargeResult, bool, error) {
		gwMu.Lock()
		defer gwMu.Unlock()
		if res, ok := settledAtGW[key]; ok {
			return res, true, nil
		}
		return payworker.ChargeResult{}, false, nil
	}

	onSettled, err := outcome.NewOnSettledTx()
	check(t, err)
	done, runErr, stopWorker := startBackground(t, ctx, func(runCtx context.Context) error {
		r := jobregistry.PaymentWorker(2, &payworker.Worker{
			Pool:        workerPool,
			Gateway:     gw,
			OnSettledTx: onSettled,
		})
		return jobs.Run(runCtx, workerPool, r)
	})

	awaitSQLOrDone(t, ctx, admin, done, runErr, 20*time.Second, 25*time.Millisecond,
		`SELECT status='uncertain' AND dispatch_count=1 AND uncertain_since IS NOT NULL FROM app.payments WHERE payment_id=$1`, accepted.PaymentID)
	_, err = admin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE queue='payments' AND args->>'payment_id'=$1`, accepted.PaymentID)
	check(t, err)

	awaitSQLOrDone(t, ctx, admin, done, runErr, 20*time.Second, 25*time.Millisecond,
		`SELECT status='succeeded' AND evidence_source='provider_inquiry' AND inquiry_count=1 AND dispatch_count=1
			AND payment_token IS NULL
			AND EXISTS (SELECT 1 FROM app.payment_facts f WHERE f.payment_id=app.payments.payment_id AND f.outcome='succeeded')
			AND EXISTS (SELECT 1 FROM app.river_job j WHERE j.queue='publish' AND j.kind='publish_event_v1' AND j.args->>'event_id'=app.payments.outcome_event_id::text)
		 FROM app.payments WHERE payment_id=$1`, accepted.PaymentID)
	charges, statuses := gw.counts(accepted.PaymentID)
	if charges != 1 || statuses != 1 {
		t.Fatalf("lost-reply payment called Charge=%d Status=%d, want 1/1 (no double charge)", charges, statuses)
	}

	// 3. Lost before reaching provider: Status returns pending -> safely retries Charge once.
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

	check(t, stopWorker())
	check(t, stopAPI())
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
	return done, func() error { return runErr }, stop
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
			return struct{}{}, backoff.Permanent(fmt.Errorf("background process exited early: %w", waitErr()))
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
	return resp.StatusCode, body, resp.Header.Get("Location")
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
