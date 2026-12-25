//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx/logtest"
	"github.com/zeromicro/go-zero/rest"

	payenqueue "example.com/backend/examples/payments/enqueue"
	payapp "example.com/backend/examples/payments/internal/app"
	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/pgtest"
)

type paymentPhaseEvent struct {
	Content  string `json:"content"`
	Phase    string `json:"phase"`
	Outcome  string `json:"outcome"`
	Cause    string `json:"cause"`
	OpRef    string `json:"op_ref"`
	Acquired int    `json:"acquired"`
}

func parsePaymentPhaseEvents(raw, opRef string) []paymentPhaseEvent {
	var out []paymentPhaseEvent
	for line := range strings.Lines(raw) {
		var ev paymentPhaseEvent
		if json.Unmarshal([]byte(line), &ev) == nil && ev.Content == "payments postgres" && (opRef == "" || ev.OpRef == opRef) {
			out = append(out, ev)
		}
	}
	return out
}

func countPaymentPhase(events []paymentPhaseEvent, phase string) int {
	n := 0
	for _, ev := range events {
		if ev.Phase == phase {
			n++
		}
	}
	return n
}

func waitPaymentsPoolIdle(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	deadline := time.Now().Add(500 * time.Millisecond)
	for pool.Stat().AcquiredConns() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := pool.Stat().AcquiredConns(); got != 0 {
		t.Fatalf("pool leaked %d acquired connections", got)
	}
}

func TestPaymentsConnectionOwnership(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	cluster := pgtest.Start(t)
	cluster.Provision(t, "..", "payments", "app,worker")
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("payments"))
	check(t, err)
	defer admin.Close(context.Background())

	newSingleSlot := func(t *testing.T, cfg postgres.Config, tr pgx.QueryTracer) *pgxpool.Pool {
		t.Helper()
		cfg.MaxConns = 1
		base, err := postgres.NewPool(ctx, "payments", cfg)
		check(t, err)
		pCfg := base.Config()
		base.Close()
		pCfg.ConnConfig.Tracer = tr
		pool, err := pgxpool.NewWithConfig(ctx, pCfg)
		check(t, err)
		t.Cleanup(pool.Close)
		return pool
	}

	mountHTTP := func(t *testing.T, paySvc *svc.Service, actor svc.Actor) http.HandlerFunc {
		t.Helper()
		srv, err := payapp.Mount(local.Config{
			Profile:       "local",
			ListenOn:      "127.0.0.1:8080",
			TimeoutMillis: 2000,
			MaxBytes:      4096,
			MaxConcurrent: 16,
		}, paySvc, actor)
		check(t, err)
		router, err := rest.NewServerless(srv.Routes)
		check(t, err)
		return router.Serve
	}

	actor := svc.Actor{TenantID: uuid.New().String(), PrincipalID: uuid.New().String()}

	postJSON := func(t *testing.T, callCtx context.Context, serve http.HandlerFunc, key string, body svc.StartRequest) *httptest.ResponseRecorder {
		t.Helper()
		raw, err := json.Marshal(body)
		check(t, err)
		req := httptest.NewRequestWithContext(callCtx, http.MethodPost, "/v1/payments", bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", `"`+key+`"`)
		w := httptest.NewRecorder()
		serve(w, req)
		return w
	}

	assertCounts := func(t *testing.T, key, paymentID string, wantPayments, wantReceipts, wantJobs int) {
		t.Helper()
		var payments, receipts, jobs int
		check(t, admin.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM app.payments WHERE payment_id::text = $1),
			(SELECT count(*) FROM app.request_receipt WHERE idempotency_key = $2),
			(SELECT count(*) FROM app.river_job WHERE args @> jsonb_build_object('payment_id', $1::text))`,
			paymentID, key).Scan(&payments, &receipts, &jobs))
		if payments != wantPayments || receipts != wantReceipts || jobs != wantJobs {
			t.Fatalf("counts for key=%s payment=%s: payments=%d receipts=%d jobs=%d, want %d/%d/%d",
				key, paymentID, payments, receipts, jobs, wantPayments, wantReceipts, wantJobs)
		}
	}

	t.Run("busy_pool_http_503_vs_parent_deadline_504_and_reuse", func(t *testing.T) {
		pool := newSingleSlot(t, cluster.Config("payments_app"), nil)
		paySvc, err := svc.New(pool)
		check(t, err)
		serve := mountHTTP(t, paySvc, actor)
		logs := logtest.NewCollector(t)

		held, err := pool.Acquire(ctx)
		check(t, err)

		busyKey := uuid.New().String()
		busyRef := idempotency.Scope{
			TenantID:    actor.TenantID,
			PrincipalID: actor.PrincipalID,
			Operation:   svc.OperationStartPayment,
			Key:         busyKey,
		}.Ref()
		beforeBusy := logs.String()
		start := time.Now()
		busyResp := postJSON(t, ctx, serve, busyKey, svc.StartRequest{
			ReservationID: uuid.New().String(),
			OrderID:       uuid.New().String(),
			AmountMinor:   1500,
			Currency:      "USD",
			PaymentToken:  "tok_synth_busy",
		})
		busyElapsed := time.Since(start)
		if busyResp.Code != http.StatusServiceUnavailable || busyElapsed >= 500*time.Millisecond {
			held.Release()
			t.Fatalf("busy pool POST = %d in %v body=%s, want 503 under 500ms", busyResp.Code, busyElapsed, busyResp.Body.String())
		}
		var busyProblem struct {
			Code string `json:"code"`
		}
		check(t, json.Unmarshal(busyResp.Body.Bytes(), &busyProblem))
		if busyProblem.Code != "dependency_unavailable" {
			held.Release()
			t.Fatalf("busy pool problem code = %q, want dependency_unavailable", busyProblem.Code)
		}
		busyEvents := parsePaymentPhaseEvents(strings.TrimPrefix(logs.String(), beforeBusy), busyRef)
		if len(busyEvents) != 1 || busyEvents[0].Phase != "acquire" || busyEvents[0].Outcome != "unavailable" || busyEvents[0].Cause != "deadline" {
			held.Release()
			t.Fatalf("unexpected busy pool events: %+v", busyEvents)
		}

		parentKey := uuid.New().String()
		parentRef := idempotency.Scope{
			TenantID:    actor.TenantID,
			PrincipalID: actor.PrincipalID,
			Operation:   svc.OperationStartPayment,
			Key:         parentKey,
		}.Ref()
		beforeParent := logs.String()
		tightCtx, stopTight := context.WithTimeout(ctx, 625*time.Millisecond)
		parentResp := postJSON(t, tightCtx, serve, parentKey, svc.StartRequest{
			ReservationID: uuid.New().String(),
			OrderID:       uuid.New().String(),
			AmountMinor:   1500,
			Currency:      "USD",
			PaymentToken:  "tok_synth_parent",
		})
		stopTight()
		if parentResp.Code != http.StatusGatewayTimeout {
			held.Release()
			t.Fatalf("parent deadline POST = %d body=%s, want 504", parentResp.Code, parentResp.Body.String())
		}
		parentEvents := parsePaymentPhaseEvents(strings.TrimPrefix(logs.String(), beforeParent), parentRef)
		if len(parentEvents) != 1 || parentEvents[0].Phase != "acquire" || parentEvents[0].Outcome != "timeout" || parentEvents[0].Cause != "deadline" {
			held.Release()
			t.Fatalf("unexpected parent deadline events: %+v", parentEvents)
		}

		cancelCtx, stopCancel := context.WithCancel(ctx)
		time.AfterFunc(15*time.Millisecond, stopCancel)
		_, _, cancelErr := paySvc.StartPayment(cancelCtx, actor, uuid.New().String(), svc.StartRequest{
			ReservationID: uuid.New().String(),
			OrderID:       uuid.New().String(),
			AmountMinor:   1500,
			Currency:      "USD",
			PaymentToken:  "tok_synth_cancel",
		})
		stopCancel()
		if !errors.Is(cancelErr, context.Canceled) {
			held.Release()
			t.Fatalf("canceled acquire returned %v, want context.Canceled", cancelErr)
		}

		getReq := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/payments/"+uuid.New().String(), http.NoBody)
		getW := httptest.NewRecorder()
		getStart := time.Now()
		serve(getW, getReq)
		getElapsed := time.Since(getStart)
		held.Release()
		if getW.Code != http.StatusServiceUnavailable || getElapsed >= 500*time.Millisecond {
			t.Fatalf("busy pool GET = %d in %v body=%s, want 503 under 500ms", getW.Code, getElapsed, getW.Body.String())
		}

		if got := pool.Stat().AcquiredConns(); got != 0 {
			t.Fatalf("busy pool left %d acquired connections", got)
		}

		invalidKey := uuid.New().String()
		invalidResp := postJSON(t, ctx, serve, invalidKey, svc.StartRequest{
			ReservationID: uuid.New().String(),
			AmountMinor:   1500,
			Currency:      "USD",
			PaymentToken:  "tok_synth_noorder",
		})
		if invalidResp.Code != http.StatusBadRequest || pool.Stat().AcquiredConns() != 0 {
			t.Fatalf("missing order_id POST = %d acquired=%d, want 400 and 0", invalidResp.Code, pool.Stat().AcquiredConns())
		}

		beforeAcq := pool.Stat().AcquireCount()
		okKey := uuid.New().String()
		okReq := svc.StartRequest{
			ReservationID: uuid.New().String(),
			OrderID:       uuid.New().String(),
			AmountMinor:   1800,
			Currency:      "USD",
			PaymentToken:  "tok_synth_reuse",
		}
		okResp := postJSON(t, ctx, serve, okKey, okReq)
		if okResp.Code != http.StatusAccepted {
			t.Fatalf("follow-up POST = %d body=%s, want 202", okResp.Code, okResp.Body.String())
		}
		if delta := pool.Stat().AcquireCount() - beforeAcq; delta != 1 {
			t.Fatalf("fresh StartPayment acquire count = %d, want 1", delta)
		}
		var accepted svc.AcceptedPayment
		check(t, json.Unmarshal(okResp.Body.Bytes(), &accepted))

		beforeReplayAcq := pool.Stat().AcquireCount()
		replayResp := postJSON(t, ctx, serve, okKey, okReq)
		if replayResp.Code != http.StatusAccepted {
			t.Fatalf("replay POST = %d body=%s, want 202", replayResp.Code, replayResp.Body.String())
		}
		if delta := pool.Stat().AcquireCount() - beforeReplayAcq; delta != 1 {
			t.Fatalf("replay StartPayment acquire count = %d, want 1", delta)
		}
		assertCounts(t, okKey, accepted.PaymentID, 1, 1, 1)
	})

	t.Run("sql_error_confirmed_abort_and_lost_commit_recovery", func(t *testing.T) {
		pool := newSingleSlot(t, cluster.Config("payments_app"), nil)
		paySvc, err := svc.New(pool)
		check(t, err)
		serve := mountHTTP(t, paySvc, actor)
		logs := logtest.NewCollector(t)

		_, err = admin.Exec(ctx, `CREATE FUNCTION app.b1_pay_fault() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				IF NEW.amount_minor = 5503 THEN
					RAISE EXCEPTION 'synthetic sql lock failure' USING ERRCODE = '55P03';
				END IF;
				IF NEW.amount_minor = 40001 THEN
					RAISE EXCEPTION 'synthetic commit abort' USING ERRCODE = '40001';
				END IF;
				RETURN NEW;
			END; $$;
			CREATE TRIGGER b1_pay_sql BEFORE INSERT ON app.payments FOR EACH ROW
				WHEN (NEW.amount_minor = 5503) EXECUTE FUNCTION app.b1_pay_fault();
			CREATE CONSTRAINT TRIGGER b1_pay_abort AFTER INSERT ON app.payments DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
				WHEN (NEW.amount_minor = 40001) EXECUTE FUNCTION app.b1_pay_fault()`)
		check(t, err)
		t.Cleanup(func() {
			_, _ = admin.Exec(context.Background(), `DROP TRIGGER IF EXISTS b1_pay_sql ON app.payments;
				DROP TRIGGER IF EXISTS b1_pay_abort ON app.payments;
				DROP FUNCTION IF EXISTS app.b1_pay_fault()`)
		})

		sqlKey := uuid.New().String()
		sqlRef := idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.PrincipalID, Operation: svc.OperationStartPayment, Key: sqlKey}.Ref()
		beforeSQL := logs.String()
		sqlResp := postJSON(t, ctx, serve, sqlKey, svc.StartRequest{
			ReservationID: uuid.New().String(),
			OrderID:       uuid.New().String(),
			AmountMinor:   5503,
			Currency:      "USD",
			PaymentToken:  "tok_synth_sql",
		})
		if sqlResp.Code != http.StatusServiceUnavailable || pool.Stat().AcquiredConns() != 0 {
			t.Fatalf("SQL 55P03 POST = %d acquired=%d, want 503 and 0", sqlResp.Code, pool.Stat().AcquiredConns())
		}
		sqlEvents := parsePaymentPhaseEvents(strings.TrimPrefix(logs.String(), beforeSQL), sqlRef)
		if countPaymentPhase(sqlEvents, "write") != 1 || countPaymentPhase(sqlEvents, "rollback") != 1 || countPaymentPhase(sqlEvents, "commit") != 0 {
			t.Fatalf("unexpected SQL failure events: %+v", sqlEvents)
		}

		abortKey := uuid.New().String()
		abortRef := idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.PrincipalID, Operation: svc.OperationStartPayment, Key: abortKey}.Ref()
		abortReq := svc.StartRequest{
			ReservationID: uuid.New().String(),
			OrderID:       uuid.New().String(),
			AmountMinor:   40001,
			Currency:      "USD",
			PaymentToken:  "tok_synth_abort",
		}
		settlementJobs := func() int {
			t.Helper()
			var n int
			check(t, admin.QueryRow(ctx, "SELECT count(*) FROM app.river_job WHERE kind = $1", payenqueue.Kind).Scan(&n))
			return n
		}
		jobsBefore := settlementJobs()
		beforeAbort := logs.String()
		abortResp := postJSON(t, ctx, serve, abortKey, abortReq)
		if abortResp.Code != http.StatusServiceUnavailable || pool.Stat().AcquiredConns() != 0 {
			t.Fatalf("commit abort 40001 POST = %d acquired=%d, want 503 and 0", abortResp.Code, pool.Stat().AcquiredConns())
		}
		abortEvents := parsePaymentPhaseEvents(strings.TrimPrefix(logs.String(), beforeAbort), abortRef)
		if countPaymentPhase(abortEvents, "write") != 1 || countPaymentPhase(abortEvents, "commit") != 1 {
			t.Fatalf("unexpected commit abort events: %+v", abortEvents)
		}
		for _, ev := range abortEvents {
			if ev.Phase == "commit" && (ev.Outcome != "aborted" || ev.Cause != pgerrcode.SerializationFailure || ev.Acquired != 0) {
				t.Fatalf("unexpected commit abort diagnostic: %+v", ev)
			}
		}
		var persistedAfterAbort int
		check(t, admin.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM app.payments WHERE reservation_id = $1) +
			(SELECT count(*) FROM app.request_receipt WHERE idempotency_key = $2)`,
			abortReq.ReservationID, abortKey).Scan(&persistedAfterAbort))
		if persistedAfterAbort != 0 {
			t.Fatalf("confirmed commit abort persisted %d payments or receipts", persistedAfterAbort)
		}
		if delta := settlementJobs() - jobsBefore; delta != 0 {
			t.Fatalf("settlement job count changed by %d after confirmed abort, want 0", delta)
		}

		_, err = admin.Exec(ctx, `DROP TRIGGER b1_pay_abort ON app.payments`)
		check(t, err)
		retryAbortResp := postJSON(t, ctx, serve, abortKey, abortReq)
		if retryAbortResp.Code != http.StatusAccepted {
			t.Fatalf("retry after confirmed abort = %d body=%s, want 202", retryAbortResp.Code, retryAbortResp.Body.String())
		}
		var retried svc.AcceptedPayment
		check(t, json.Unmarshal(retryAbortResp.Body.Bytes(), &retried))
		assertCounts(t, abortKey, retried.PaymentID, 1, 1, 1)
		if delta := settlementJobs() - jobsBefore; delta != 1 {
			t.Fatalf("settlement job count changed by %d after successful retry, want 1", delta)
		}

		gate := cluster.Gate(t, "payments_app")
		defer gate.Drop()
		var gateOnce sync.Once
		gatedPool := newSingleSlot(t, gate.Config, &commitTracer{onCommit: func() { gateOnce.Do(gate.Hold) }})
		gatedSvc, err := svc.New(gatedPool)
		check(t, err)
		gatedServe := mountHTTP(t, gatedSvc, actor)

		lostKey := uuid.New().String()
		lostRef := idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.PrincipalID, Operation: svc.OperationStartPayment, Key: lostKey}.Ref()
		lostReq := svc.StartRequest{
			ReservationID: uuid.New().String(),
			OrderID:       uuid.New().String(),
			AmountMinor:   5500,
			Currency:      "USD",
			PaymentToken:  "tok_synth_lost",
		}
		beforeLost := logs.String()
		lostCh := make(chan *httptest.ResponseRecorder, 1)
		go func() { lostCh <- postJSON(t, ctx, gatedServe, lostKey, lostReq) }()
		gate.Wait(t)
		var committedID string
		check(t, admin.QueryRow(ctx, `SELECT response->>'payment_id' FROM app.request_receipt WHERE idempotency_key = $1`, lostKey).Scan(&committedID))
		gate.Drop()
		lostResp := <-lostCh
		if lostResp.Code != http.StatusInternalServerError || lostResp.Header().Get("Location") != "" {
			t.Fatalf("lost commit POST = %d loc=%q body=%s, want 500 without Location", lostResp.Code, lostResp.Header().Get("Location"), lostResp.Body.String())
		}
		var lostProblem struct {
			Code string `json:"code"`
		}
		check(t, json.Unmarshal(lostResp.Body.Bytes(), &lostProblem))
		if lostProblem.Code != "outcome_unknown" || strings.Contains(lostResp.Body.String(), committedID) {
			t.Fatalf("unexpected lost commit problem: %s", lostResp.Body.String())
		}
		waitPaymentsPoolIdle(t, gatedPool)
		lostEvents := parsePaymentPhaseEvents(strings.TrimPrefix(logs.String(), beforeLost), lostRef)
		if countPaymentPhase(lostEvents, "write") != 1 || countPaymentPhase(lostEvents, "commit") != 1 {
			t.Fatalf("unexpected lost commit events: %+v", lostEvents)
		}
		for _, ev := range lostEvents {
			if ev.Phase == "commit" && ev.Outcome != "outcome_unknown" {
				t.Fatalf("lost commit diagnostic = %+v, want outcome_unknown", ev)
			}
		}

		recoveredResp := postJSON(t, ctx, serve, lostKey, lostReq)
		if recoveredResp.Code != http.StatusAccepted || recoveredResp.Header().Get("Location") != "/v1/payments/"+committedID {
			t.Fatalf("replay after lost commit = %d loc=%q body=%s, want 202 for %s",
				recoveredResp.Code, recoveredResp.Header().Get("Location"), recoveredResp.Body.String(), committedID)
		}
		var recovered svc.AcceptedPayment
		check(t, json.Unmarshal(recoveredResp.Body.Bytes(), &recovered))
		if recovered.PaymentID != committedID {
			t.Fatalf("recovered payment_id = %q, want %q", recovered.PaymentID, committedID)
		}
		assertCounts(t, lostKey, committedID, 1, 1, 1)
	})
}
