//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx/logtest"
	"github.com/zeromicro/go-zero/rest"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/httpprovider"
	payapp "example.com/backend/examples/payments/internal/app"
	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/examples/payments/provider"
	payrecover "example.com/backend/examples/payments/recover"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/paymenttest"
	"example.com/backend/tests/fixtures/pgtest"
)

type commitTracer struct {
	onCommit func()
	once     sync.Once
}

func (c *commitTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.EqualFold(data.SQL, "commit") && c.onCommit != nil {
		c.once.Do(c.onCommit)
	}
	return ctx
}

func (*commitTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type nthCommitTracer struct {
	target  int
	onMatch func()
	mu      sync.Mutex
	count   int
}

func (c *nthCommitTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.EqualFold(data.SQL, "commit") {
		c.mu.Lock()
		c.count++
		n := c.count
		c.mu.Unlock()
		if n == c.target && c.onMatch != nil {
			c.onMatch()
		}
	}
	return ctx
}

func (*nthCommitTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	addr := ln.Addr().String()
	check(t, ln.Close())
	return addr
}

func waitReady(t *testing.T, baseURL string, logs *syncBuffer) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	client := &http.Client{Timeout: 500 * time.Millisecond}
	for time.Now().Before(deadline) {
		resp, err := client.Get(baseURL + "/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("api %s did not become ready:\n%s", baseURL, logs.String())
}

func postPayment(t *testing.T, baseURL, idemKey string, body map[string]any) (int, []byte, string) {
	t.Helper()
	raw, err := json.Marshal(body)
	check(t, err)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, baseURL+"/v1/payments", bytes.NewReader(raw))
	check(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", `"`+idemKey+`"`)
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	check(t, err)
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	check(t, err)
	return resp.StatusCode, out, resp.Header.Get("Location")
}

func getPayment(t *testing.T, baseURL, paymentID string) (int, svc.PaymentView) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/v1/payments/"+paymentID, http.NoBody)
	check(t, err)
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	check(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	check(t, err)
	var view svc.PaymentView
	if resp.StatusCode == http.StatusOK {
		check(t, json.Unmarshal(raw, &view))
	}
	return resp.StatusCode, view
}

func runWorkerUntil(t *testing.T, ctx context.Context, admin *pgx.Conn, pool *pgxpool.Pool, prov provider.Provider, settleWait time.Duration, cond string, args ...any) {
	t.Helper()
	r := jobs.NewRegistry()
	r.SetStopBudget(payworker.DefaultSoftStop, payworker.DefaultDrain)
	jobs.Register(r, payenqueue.Queue, 2, &payworker.Worker{
		Pool:               pool,
		Provider:           prov,
		OnSettledTx:        payworker.RecordFactTx,
		CallTimeout:        2 * time.Second,
		DispatchSettleWait: settleWait,
	})
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- jobs.Run(runCtx, pool, r) }()
	defer func() {
		stop()
		check(t, <-done)
	}()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		var ok bool
		check(t, admin.QueryRow(ctx, cond, args...).Scan(&ok))
		if ok {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("condition timed out: %s", cond)
}

func TestPaymentReconciliationSuite(suiteT *testing.T) {
	t := suiteT
	cluster := pgtest.Start(t)
	cluster.Provision(t, "..", "payments", "app,worker")
	cluster.Prepare(t, "provider", "app")

	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()

	payAdmin, err := pgx.Connect(ctx, cluster.AdminDSN("payments"))
	check(t, err)
	defer payAdmin.Close(t.Context())

	provAdmin, err := pgx.Connect(ctx, cluster.AdminDSN("provider"))
	check(t, err)
	defer provAdmin.Close(t.Context())
	check(t, paymenttest.Provision(ctx, provAdmin))

	verifyBytes, err := os.ReadFile("../verify.sql")
	check(t, err)
	var verifyOK bool
	check(t, payAdmin.QueryRow(ctx, string(verifyBytes)).Scan(&verifyOK))
	if !verifyOK {
		t.Fatal("payments verify.sql returned false")
	}

	appCfg := cluster.Config("payments_app")
	workerCfg := cluster.Config("payments_worker")
	provCfg := cluster.Config("provider_app")

	appPool, err := postgres.NewPool(ctx, "payments", appCfg)
	check(t, err)
	defer appPool.Close()
	workerPool, err := postgres.NewWorkerPool(ctx, "payments", workerCfg)
	check(t, err)
	defer workerPool.Close()
	provPool, err := postgres.NewPool(ctx, "provider", provCfg)
	check(t, err)
	defer provPool.Close()

	sim := paymenttest.Start(t, provPool)
	workerClient, err := httpprovider.New(sim.Config())
	check(t, err)
	t.Cleanup(workerClient.CloseIdleConnections)
	opClient, err := httpprovider.New(sim.OperatorConfig())
	check(t, err)
	t.Cleanup(opClient.CloseIdleConnections)

	paySvc, err := svc.New(appPool)
	check(t, err)
	check(t, paySvc.CheckAccess(ctx))

	binDir := t.TempDir()
	apiBin := filepath.Join(binDir, "payments-api")
	workerBin := filepath.Join(binDir, "payments-worker")
	recoverBin := filepath.Join(binDir, "payment-recover")
	for _, b := range []struct{ out, pkg string }{
		{apiBin, "../cmd/api"},
		{workerBin, "../cmd/worker"},
		{recoverBin, "../cmd/payment-recover"},
	} {
		cmd := exec.CommandContext(ctx, "go", "build", "-o", b.out, b.pkg)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", b.pkg, err, out)
		}
	}

	const (
		tenantID    = "10000000-0000-4000-8000-0000000000aa"
		principalID = "20000000-0000-4000-8000-0000000000bb"
	)
	actor := svc.Actor{TenantID: tenantID, PrincipalID: principalID}

	assertFacts := func(t *testing.T, reservationID string, wantSucceeded, wantDeclined int) {
		t.Helper()
		var succ, dec int
		check(t, payAdmin.QueryRow(ctx, `SELECT
			count(*) FILTER (WHERE outcome = 'succeeded'),
			count(*) FILTER (WHERE outcome = 'declined')
			FROM app.payment_facts WHERE tenant_id = $1 AND reservation_id = $2`, tenantID, reservationID).Scan(&succ, &dec))
		if succ != wantSucceeded || dec != wantDeclined {
			t.Fatalf("facts for reservation %s: succeeded=%d declined=%d, want %d/%d",
				reservationID, succ, dec, wantSucceeded, wantDeclined)
		}
	}

	assertCounts := func(t *testing.T, reservationID string, wantCmd, wantInq, wantDebits int) {
		t.Helper()
		cmds, inqs, debits, err := sim.CountsForReservation(ctx, reservationID)
		check(t, err)
		if cmds != wantCmd || inqs != wantInq || debits != wantDebits {
			t.Fatalf("provider counts for %s: commands=%d inquiries=%d debits=%d, want %d/%d/%d",
				reservationID, cmds, inqs, debits, wantCmd, wantInq, wantDebits)
		}
	}

	t.Run("newPaymentRequiresOrder", func(t *testing.T) {
		resID, key := uuid.NewString(), uuid.NewString()
		_, _, err := paySvc.StartPayment(ctx, actor, key, svc.StartRequest{
			ReservationID: resID, AmountMinor: 1200, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		if !errors.Is(err, svc.ErrInvalid) {
			t.Errorf("new payment without an order: %v", err)
		}
		var clean bool
		check(t, payAdmin.QueryRow(ctx, `SELECT
			NOT EXISTS (SELECT FROM app.payments WHERE reservation_id=$1)
			AND NOT EXISTS (SELECT FROM app.request_receipt WHERE idempotency_key=$2)`, resID, key).Scan(&clean))
		if !clean {
			t.Fatal("payment or receipt created without an order")
		}
	})

	t.Run("lostReplyAfterCommitAndProcessRestart", func(t *testing.T) {
		resID := uuid.NewString()
		orderID := uuid.NewString()
		idemKey := uuid.NewString()

		apiAddr1 := freePort(t)
		apiCfgPath := filepath.Join(t.TempDir(), "api.yaml")
		apiCfgBytes, err := json.Marshal(map[string]any{
			"Profile":       "local",
			"ListenOn":      apiAddr1,
			"TimeoutMillis": 2000,
			"MaxBytes":      4096,
			"MaxConcurrent": 16,
			"TenantID":      tenantID,
			"PrincipalID":   principalID,
			"Postgres":      appCfg,
		})
		check(t, err)
		check(t, os.WriteFile(apiCfgPath, apiCfgBytes, 0o600))

		workerCfgPath := filepath.Join(t.TempDir(), "worker.yaml")
		workerCfgBytes, err := json.Marshal(map[string]any{
			"Postgres":                 workerCfg,
			"Provider":                 sim.Config(),
			"DispatchSettleWaitMillis": 50,
		})
		check(t, err)
		check(t, os.WriteFile(workerCfgPath, workerCfgBytes, 0o600))

		var api1Buf, worker1Buf syncBuffer
		api1 := exec.Command(apiBin, "-f", apiCfgPath)
		api1.Stdout = &api1Buf
		api1.Stderr = &api1Buf
		check(t, api1.Start())
		t.Cleanup(func() {
			if api1.Process != nil {
				_ = api1.Process.Kill()
				_ = api1.Wait()
			}
		})
		waitReady(t, "http://"+apiAddr1, &api1Buf)

		status, body, loc := postPayment(t, "http://"+apiAddr1, idemKey, map[string]any{
			"reservation_id": resID,
			"order_id":       orderID,
			"amount_minor":   4200,
			"currency":       "USD",
			"payment_token":  "tok_synth_ok",
		})
		if status != http.StatusAccepted {
			t.Fatalf("initial POST status=%d body=%s", status, body)
		}
		var accepted1 svc.AcceptedPayment
		check(t, json.Unmarshal(body, &accepted1))
		if accepted1.PaymentID == "" || loc != "/v1/payments/"+accepted1.PaymentID {
			t.Fatalf("unexpected accepted response: %+v loc=%q", accepted1, loc)
		}

		committed := make(chan string)
		sim.QueueCharge(accepted1.PaymentID, paymenttest.ChargeAction{
			HoldCommittedAttempt: committed,
		})

		worker1 := exec.Command(workerBin, "-f", workerCfgPath)
		worker1.Stdout = &worker1Buf
		worker1.Stderr = &worker1Buf
		check(t, worker1.Start())
		t.Cleanup(func() {
			if worker1.Process != nil {
				_ = worker1.Process.Kill()
				_ = worker1.Wait()
			}
		})

		var wireAttempt string
		select {
		case wireAttempt = <-committed:
		case <-time.After(15 * time.Second):
			t.Fatalf("provider did not commit charge; worker1 logs:\n%s", worker1Buf.String())
		}

		var activeAttempt string
		check(t, payAdmin.QueryRow(ctx, `SELECT active_attempt_id::text FROM app.payments
			WHERE payment_id=$1 AND status='dispatching'`, accepted1.PaymentID).Scan(&activeAttempt))
		if wireAttempt == "" || wireAttempt != activeAttempt {
			t.Fatalf("X-Attempt-Id %q differs from active_attempt_id %q", wireAttempt, activeAttempt)
		}
		check(t, worker1.Process.Kill())
		_ = worker1.Wait()
		check(t, api1.Process.Kill())
		_ = api1.Wait()

		var (
			crashedStatus     string
			crashedChargeID   *string
			crashedScope      *string
			crashedAttemptID  *string
			crashedDispatches int64
			crashedInquiries  int64
		)
		check(t, payAdmin.QueryRow(ctx, `SELECT status, provider_charge_id, dedupe_scope, active_attempt_id::text, dispatch_count, inquiry_count
			FROM app.payments WHERE payment_id=$1`, accepted1.PaymentID).
			Scan(&crashedStatus, &crashedChargeID, &crashedScope, &crashedAttemptID, &crashedDispatches, &crashedInquiries))
		wantScope := workerClient.Capabilities().DedupeScope
		if crashedStatus != "dispatching" || crashedChargeID != nil ||
			crashedScope == nil || *crashedScope != wantScope || crashedDispatches != 1 || crashedInquiries != 0 {
			t.Fatalf("expected unresolved state after crash: status=%q charge_id=%v scope=%v dispatch=%d inquiry=%d",
				crashedStatus, crashedChargeID, crashedScope, crashedDispatches, crashedInquiries)
		}
		if crashedAttemptID == nil || *crashedAttemptID != wireAttempt {
			t.Fatal("crash lost the active provider attempt")
		}
		var provAuditKey string
		check(t, provAdmin.QueryRow(ctx, `SELECT idempotency_key FROM app.provider_audit_log
			WHERE kind='charge_command' AND merchant_ref=$1`, accepted1.PaymentID).Scan(&provAuditKey))
		if provAuditKey != accepted1.PaymentID {
			t.Fatalf("provider audit idempotency_key=%q, want payment_id=%q", provAuditKey, accepted1.PaymentID)
		}
		assertFacts(t, resID, 0, 0)
		assertCounts(t, resID, 1, 0, 1)

		_, err = payAdmin.Exec(ctx, `UPDATE app.river_leader SET expires_at = now() - interval '1 second'`)
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job
			SET attempted_at = now() - interval '2 minutes', scheduled_at = now() - interval '2 minutes'
			WHERE args @> jsonb_build_object('payment_id', $1::text) AND state IN ('running', 'retryable')`, accepted1.PaymentID)
		check(t, err)

		apiAddr2 := freePort(t)
		apiCfgPath2 := filepath.Join(t.TempDir(), "api2.yaml")
		apiCfgBytes2, err := json.Marshal(map[string]any{
			"Profile":       "local",
			"ListenOn":      apiAddr2,
			"TimeoutMillis": 2000,
			"MaxBytes":      4096,
			"MaxConcurrent": 16,
			"TenantID":      tenantID,
			"PrincipalID":   principalID,
			"Postgres":      appCfg,
		})
		check(t, err)
		check(t, os.WriteFile(apiCfgPath2, apiCfgBytes2, 0o600))

		var api2Buf, worker2Buf syncBuffer
		api2 := exec.Command(apiBin, "-f", apiCfgPath2)
		api2.Stdout = &api2Buf
		api2.Stderr = &api2Buf
		check(t, api2.Start())
		defer func() {
			_ = api2.Process.Kill()
			_ = api2.Wait()
		}()
		waitReady(t, "http://"+apiAddr2, &api2Buf)

		worker2 := exec.Command(workerBin, "-f", workerCfgPath)
		worker2.Stdout = &worker2Buf
		worker2.Stderr = &worker2Buf
		check(t, worker2.Start())
		defer func() {
			_ = worker2.Process.Kill()
			_ = worker2.Wait()
		}()

		status2, body2, loc2 := postPayment(t, "http://"+apiAddr2, idemKey, map[string]any{
			"reservation_id": resID,
			"order_id":       orderID,
			"amount_minor":   4200,
			"currency":       "USD",
			"payment_token":  "tok_synth_ok",
		})
		if status2 != http.StatusAccepted {
			t.Fatalf("replayed POST after restart status=%d body=%s", status2, body2)
		}
		var accepted2 svc.AcceptedPayment
		check(t, json.Unmarshal(body2, &accepted2))
		if accepted2.PaymentID != accepted1.PaymentID || loc2 != loc {
			t.Fatalf("replay created different payment_id: got %q want %q", accepted2.PaymentID, accepted1.PaymentID)
		}

		deadline := time.Now().Add(20 * time.Second)
		var finalView svc.PaymentView
		for time.Now().Before(deadline) {
			code, view := getPayment(t, "http://"+apiAddr2, accepted1.PaymentID)
			if code == http.StatusOK && view.Status == "succeeded" {
				finalView = view
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if finalView.Status != "succeeded" || finalView.OrderID != orderID {
			t.Fatalf("payment did not reconcile to succeeded after restart: view=%+v\nworker2 logs:\n%s", finalView, worker2Buf.String())
		}

		charges, err := sim.ChargesForReference(ctx, accepted1.PaymentID)
		check(t, err)
		if len(charges) != 1 {
			t.Fatalf("expected 1 provider charge, got %+v", charges)
		}
		var (
			dbChargeID     string
			dbScope        string
			outcomeEventID string
			evidenceSource string
			dispatchCount  int64
			inquiryCount   int64
			uncertainSet   bool
			tokenScrubbed  bool
			jobState       string
			jobCount       int
		)
		check(t, payAdmin.QueryRow(ctx, `SELECT p.provider_charge_id, p.dedupe_scope, p.outcome_event_id::text, p.evidence_source,
				p.dispatch_count, p.inquiry_count, p.uncertain_since IS NOT NULL, p.payment_token IS NULL, j.state::text,
				(SELECT count(*) FROM app.river_job rj WHERE rj.args @> jsonb_build_object('payment_id', p.payment_id::text))
			FROM app.payments p
			JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
			WHERE p.payment_id = $1`, accepted1.PaymentID).
			Scan(&dbChargeID, &dbScope, &outcomeEventID, &evidenceSource, &dispatchCount, &inquiryCount, &uncertainSet, &tokenScrubbed, &jobState, &jobCount))
		if dbChargeID != charges[0].ID || dbScope != wantScope || outcomeEventID == "" || evidenceSource != payworker.EvidenceProviderInquiry ||
			dispatchCount != 1 || inquiryCount != 1 || !uncertainSet || !tokenScrubbed || jobState != "completed" || jobCount != 1 {
			t.Fatalf("unexpected reconciled row: chargeID=%q scope=%q eventID=%q evidence=%q dispatch=%d inquiry=%d uncertain=%v scrubbed=%v job=%q jobCount=%d",
				dbChargeID, dbScope, outcomeEventID, evidenceSource, dispatchCount, inquiryCount, uncertainSet, tokenScrubbed, jobState, jobCount)
		}
		assertCounts(t, resID, 1, 1, 1)
		assertFacts(t, resID, 1, 0)
		var factEventID, factOrderID, factChargeID, factEvidence string
		check(t, payAdmin.QueryRow(ctx, `SELECT event_id::text, COALESCE(order_id::text, ''), COALESCE(provider_charge_id, ''), evidence_source
			FROM app.payment_facts WHERE tenant_id=$1 AND reservation_id=$2`, tenantID, resID).
			Scan(&factEventID, &factOrderID, &factChargeID, &factEvidence))
		if factEventID != outcomeEventID || factOrderID != orderID || factChargeID != charges[0].ID || factEvidence != payworker.EvidenceProviderInquiry {
			t.Fatalf("payment_facts mismatch: event=%q order=%q charge=%q evidence=%q", factEventID, factOrderID, factChargeID, factEvidence)
		}

		dupStatus, dupBody, _ := postPayment(t, "http://"+apiAddr2, uuid.NewString(), map[string]any{
			"reservation_id": resID,
			"order_id":       orderID,
			"amount_minor":   4200,
			"currency":       "USD",
			"payment_token":  "tok_synth_ok",
		})
		if dupStatus != http.StatusConflict {
			t.Fatalf("second key for settled reservation after restart status=%d body=%s, want 409", dupStatus, dupBody)
		}

		combinedLogs := api1Buf.String() + api2Buf.String() + worker1Buf.String() + worker2Buf.String()
		for _, secret := range []string{sim.APIKey, sim.OperatorAPIKey, "tok_synth_ok", idemKey} {
			if strings.Contains(combinedLogs, secret) {
				t.Fatalf("sensitive marker %q leaked into process logs", secret)
			}
		}
	})

	t.Run("normalSuccessAndDefinitiveDeclineControls", func(t *testing.T) {
		orderOK := uuid.NewString()
		resOK := uuid.NewString()
		accOK, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resOK, OrderID: orderOK, AmountMinor: 1900, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND uncertain_since IS NULL AND dispatch_count=1 AND inquiry_count=0 AND payment_token IS NULL FROM app.payments WHERE payment_id=$1`, accOK.PaymentID)
		assertCounts(t, resOK, 1, 0, 1)
		assertFacts(t, resOK, 1, 0)

		orderRetry := uuid.NewString()
		resDec := uuid.NewString()
		idemKeyDec := uuid.NewString()
		accDec, _, err := paySvc.StartPayment(ctx, actor, idemKeyDec, svc.StartRequest{
			ReservationID: resDec, OrderID: orderRetry, AmountMinor: 2100, Currency: "USD", PaymentToken: "tok_synth_decline",
		})
		check(t, err)
		sim.QueueCharge(accDec.PaymentID, paymenttest.ChargeAction{
			DeclineCode:     "insufficient_funds",
			DropAfterCommit: true,
		})
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='declined' AND decline_code='insufficient_funds' AND evidence_source='provider_inquiry' AND uncertain_since IS NOT NULL FROM app.payments WHERE payment_id=$1`, accDec.PaymentID)
		assertCounts(t, resDec, 1, 1, 0)
		assertFacts(t, resDec, 0, 1)

		replayedDec, outcomeDec, err := paySvc.StartPayment(ctx, actor, idemKeyDec, svc.StartRequest{
			ReservationID: resDec, OrderID: orderRetry, AmountMinor: 2100, Currency: "USD", PaymentToken: "tok_synth_decline",
		})
		check(t, err)
		if outcomeDec != idempotency.OutcomeReplayed || replayedDec.PaymentID != accDec.PaymentID || replayedDec.Status != "pending" {
			t.Fatalf("replay of original declined key got %+v outcome=%q", replayedDec, outcomeDec)
		}
		viewDec, err := paySvc.GetPayment(ctx, actor, accDec.PaymentID)
		check(t, err)
		if viewDec.Status != "declined" || viewDec.DeclineCode != "insufficient_funds" || viewDec.OrderID != orderRetry {
			t.Fatalf("GET declined payment returned %+v", viewDec)
		}

		rejectedKey := uuid.NewString()
		if _, _, err := paySvc.StartPayment(ctx, actor, rejectedKey, svc.StartRequest{
			ReservationID: resDec, OrderID: orderRetry, AmountMinor: 2100, Currency: "USD", PaymentToken: "tok_synth_ok",
		}); !errors.Is(err, svc.ErrConflict) {
			t.Fatalf("new payment on declined reservation got %v, want svc.ErrConflict", err)
		}
		var decPayments, decReceipts, decJobs int
		check(t, payAdmin.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM app.payments WHERE tenant_id=$1 AND reservation_id=$2),
			(SELECT count(*) FROM app.request_receipt WHERE idempotency_key=$3),
			(SELECT count(*) FROM app.river_job WHERE args @> jsonb_build_object('payment_id', $4::text))`,
			tenantID, resDec, rejectedKey, accDec.PaymentID).Scan(&decPayments, &decReceipts, &decJobs))
		if decPayments != 1 || decReceipts != 0 || decJobs != 1 {
			t.Fatalf("rejected payment on declined reservation mutated state: payments=%d receipts=%d jobs=%d", decPayments, decReceipts, decJobs)
		}
		assertCounts(t, resDec, 1, 1, 0)
		assertFacts(t, resDec, 0, 1)

		resNew := uuid.NewString()
		accNewRes, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resNew, OrderID: orderRetry, AmountMinor: 2100, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		if accNewRes.PaymentID == accDec.PaymentID {
			t.Fatal("fresh payment on new reservation reused declined payment_id")
		}
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='succeeded' FROM app.payments WHERE payment_id=$1`, accNewRes.PaymentID)
		assertCounts(t, resNew, 1, 0, 1)
		assertFacts(t, resNew, 1, 0)

		var decFactRes, decFactOrder, decFactPay, okFactRes, okFactOrder, okFactPay string
		check(t, payAdmin.QueryRow(ctx, `SELECT reservation_id::text, COALESCE(order_id::text, ''), payment_id::text
			FROM app.payment_facts WHERE tenant_id=$1 AND reservation_id=$2 AND outcome='declined'`,
			tenantID, resDec).Scan(&decFactRes, &decFactOrder, &decFactPay))
		check(t, payAdmin.QueryRow(ctx, `SELECT reservation_id::text, COALESCE(order_id::text, ''), payment_id::text
			FROM app.payment_facts WHERE tenant_id=$1 AND reservation_id=$2 AND outcome='succeeded'`,
			tenantID, resNew).Scan(&okFactRes, &okFactOrder, &okFactPay))
		if decFactRes != resDec || okFactRes != resNew || decFactOrder != orderRetry || okFactOrder != orderRetry || decFactPay == okFactPay {
			t.Fatalf("fact correlation mismatch: declined=(%s,%s,%s) succeeded=(%s,%s,%s)",
				decFactRes, decFactOrder, decFactPay, okFactRes, okFactOrder, okFactPay)
		}

		resRaceKeys := uuid.NewString()
		keyA := uuid.NewString()
		keyB := uuid.NewString()
		startBarrier := make(chan struct{})
		type raceRes struct {
			acc svc.AcceptedPayment
			out idempotency.Outcome
			err error
		}
		results := make(chan raceRes, 2)
		for _, k := range []string{keyA, keyB} {
			go func(idem string) {
				<-startBarrier
				acc, out, runErr := paySvc.StartPayment(ctx, actor, idem, svc.StartRequest{
					ReservationID: resRaceKeys, OrderID: orderRetry, AmountMinor: 2200, Currency: "USD", PaymentToken: "tok_synth_ok",
				})
				results <- raceRes{acc: acc, out: out, err: runErr}
			}(k)
		}
		close(startBarrier)
		var winners, conflicts int
		var winnerID string
		for range 2 {
			r := <-results
			switch {
			case r.err == nil && r.out == idempotency.OutcomeCreated:
				winners++
				winnerID = r.acc.PaymentID
			case errors.Is(r.err, svc.ErrConflict):
				conflicts++
			default:
				t.Fatalf("unexpected concurrent reservation race result: %+v", r)
			}
		}
		if winners != 1 || conflicts != 1 || winnerID == "" {
			t.Fatalf("expected 1 winner and 1 conflict, got winners=%d conflicts=%d", winners, conflicts)
		}
		var racePayments, raceReceipts, raceJobs int
		check(t, payAdmin.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM app.payments WHERE tenant_id=$1 AND reservation_id=$2),
			(SELECT count(*) FROM app.request_receipt WHERE idempotency_key IN ($3, $4)),
			(SELECT count(*) FROM app.river_job WHERE args @> jsonb_build_object('payment_id', $5::text))`,
			tenantID, resRaceKeys, keyA, keyB, winnerID).Scan(&racePayments, &raceReceipts, &raceJobs))
		if racePayments != 1 || raceReceipts != 1 || raceJobs != 1 {
			t.Fatalf("concurrent race left extraneous state: payments=%d receipts=%d jobs=%d", racePayments, raceReceipts, raceJobs)
		}
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='succeeded' FROM app.payments WHERE payment_id=$1`, winnerID)
		assertCounts(t, resRaceKeys, 1, 0, 1)
		assertFacts(t, resRaceKeys, 1, 0)
	})

	resumePayment := func(t *testing.T, paymentID string) {
		t.Helper()
		tag, err := payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now()
			WHERE args @> jsonb_build_object('payment_id', $1::text) AND state IN ('available', 'retryable', 'scheduled')`, paymentID)
		check(t, err)
		if tag.RowsAffected() != 1 {
			t.Fatalf("expected one open payment job, got %d", tag.RowsAffected())
		}
	}

	t.Run("ambiguousDeclineAfterDebit", func(t *testing.T) {
		resID := uuid.NewString()
		acc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resID, OrderID: uuid.NewString(), AmountMinor: 4200, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{
			ChargeID: "chg-1",
			RawReply: `{"id":"chg-1","merchant_ref":"` + acc.PaymentID + `","amount_minor":4200,"currency":"USD",
				"status":"succeeded","status":"declined","decline_code":"declined"}`,
		})
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND last_error_code='payment_invalid_reply' AND provider_charge_id IS NULL
				FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		assertCounts(t, resID, 1, 0, 1)
		assertFacts(t, resID, 0, 0)
		resumePayment(t, acc.PaymentID)
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND evidence_source='provider_inquiry' FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		assertCounts(t, resID, 1, 1, 1)
		assertFacts(t, resID, 1, 0)
	})

	t.Run("invalidEvidenceUntilVerifiedInquiry", func(t *testing.T) {
		resID := uuid.NewString()
		acc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resID, OrderID: uuid.NewString(), AmountMinor: 4200, Currency: "USD", PaymentToken: "tok_synth_async",
		})
		check(t, err)
		const badID = `"id":"chg/1","status":"processing"`
		charge := func(fields string) string {
			return `{` + fields + `,"merchant_ref":"` + acc.PaymentID + `","amount_minor":4200,"currency":"USD"}`
		}
		sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{RawReply: charge(badID)})
		sim.QueueInquiry(acc.PaymentID,
			paymenttest.InquiryAction{RawReply: `{"charges":[` + charge(badID) + `]}`},
			paymenttest.InquiryAction{RawReply: `{"charges":[` + charge(`"id":"chg-1","status":"succeeded","status":"declined","decline_code":"declined"`) + `]}`},
		)
		for inquiries := range 3 {
			runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
				`SELECT status='uncertain' AND dispatch_count=1 AND inquiry_count=$2 AND provider_charge_id IS NULL
					AND not_found_since IS NULL AND last_error_code='payment_invalid_reply'
					FROM app.payments WHERE payment_id=$1`, acc.PaymentID, inquiries)
			assertCounts(t, resID, 1, inquiries, 0)
			assertFacts(t, resID, 0, 0)
			resumePayment(t, acc.PaymentID)
		}
		charges, err := sim.ChargesForReference(ctx, acc.PaymentID)
		check(t, err)
		if len(charges) != 1 {
			t.Fatalf("got %d charges, want one", len(charges))
		}
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='processing' AND provider_charge_id=$2 AND inquiry_count=3 FROM app.payments WHERE payment_id=$1`,
			acc.PaymentID, charges[0].ID)
		assertFacts(t, resID, 0, 0)
		check(t, sim.SettleCharge(ctx, charges[0].ID, "succeeded", ""))
		resumePayment(t, acc.PaymentID)
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND provider_charge_id=$2 AND dispatch_count=1 AND inquiry_count=4 FROM app.payments WHERE payment_id=$1`,
			acc.PaymentID, charges[0].ID)
		assertCounts(t, resID, 1, 4, 1)
		assertFacts(t, resID, 1, 0)
	})

	t.Run("legacyChargeRequiresExactVerifiedReference", func(t *testing.T) {
		resID := uuid.NewString()
		acc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resID, OrderID: uuid.NewString(), AmountMinor: 4200, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		const legacyID = `chg\legacy`
		sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{ChargeID: legacyID})
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND dispatch_count=1 AND provider_charge_id IS NULL FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		assertCounts(t, resID, 1, 0, 1)
		assertFacts(t, resID, 0, 0)

		handler := payrecover.Handler{
			Provider: workerClient, Verify: opClient.VerifyCharge, OnSettledTx: payworker.RecordFactTx,
			DispatchSettleWait: time.Millisecond,
		}
		baseline, err := payrecover.Inspect(ctx, workerPool, acc.PaymentID, handler)
		check(t, err)
		if baseline.JobAttempt != 1 || baseline.JobState == "running" {
			t.Fatalf("unexpected first attempt state %q, attempt %d", baseline.JobState, baseline.JobAttempt)
		}
		approval := payrecover.Approval{
			ID: uuid.NewString(), PaymentID: acc.PaymentID, Action: payrecover.ActionConfirmSucceeded,
			Actor: "ops-pay", Reason: "reconcile stored charge against provider ledger",
			ExpectedStatus: "uncertain", ExpectedDispatchCount: 1, ExpectedJobState: baseline.JobState, ExpectedJobAttempt: 1,
			ProviderName: "simpay", ProviderChargeID: legacyID, RequireProviderCheck: true,
		}
		if _, err := payrecover.Run(ctx, workerPool, approval, handler); !errors.Is(err, payrecover.ErrIneligible) {
			t.Fatalf("cannot introduce an unusable ID in recovery, got %v", err)
		}
		assertFacts(t, resID, 0, 0)

		_, err = payAdmin.Exec(ctx, `UPDATE app.payments SET status='processing', provider_name='simpay',
			provider_charge_id=$2, payment_token=NULL, uncertain_since=NULL, last_error_code=NULL WHERE payment_id=$1`, acc.PaymentID, legacyID)
		check(t, err)
		resumePayment(t, acc.PaymentID)
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT p.status='needs_reconciliation' AND p.provider_charge_id=$2 AND j.state='cancelled'
				FROM app.payments p JOIN app.river_job j ON j.id=p.river_job_id WHERE p.payment_id=$1`, acc.PaymentID, legacyID)
		approval.ExpectedStatus, approval.ExpectedInquiryCount = "needs_reconciliation", 1
		approval.ExpectedJobState, approval.ExpectedJobAttempt = "cancelled", 2
		noRef := sim.OperatorConfig()
		noRef.DisableLookupByRef = true
		disabled, err := httpprovider.New(noRef)
		check(t, err)
		t.Cleanup(disabled.CloseIdleConnections)
		blocked := handler
		blocked.Verify = disabled.VerifyCharge
		if _, err := payrecover.Run(ctx, workerPool, approval, blocked); err == nil {
			t.Fatal("confirmed a legacy ID while reference lookup was disabled")
		}
		assertCounts(t, resID, 1, 1, 1)
		sim.QueueInquiry(acc.PaymentID,
			paymenttest.InquiryAction{MismatchAmount: true},
			paymenttest.InquiryAction{RawReply: `{"charges":[{"id":"other","merchant_ref":"` + acc.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded"}]}`},
		)
		for range 2 {
			if _, err := payrecover.Run(ctx, workerPool, approval, handler); !errors.Is(err, payrecover.ErrIneligible) {
				t.Fatalf("accepted conflicting evidence: %v", err)
			}
			assertFacts(t, resID, 0, 0)
		}
		rep, err := payrecover.Run(ctx, workerPool, approval, handler)
		check(t, err)
		if rep.Status != "succeeded" || rep.ProviderChargeID != legacyID || rep.EvidenceSource != payworker.EvidenceOperatorVerified ||
			len(rep.Decisions) != 1 || rep.Decisions[0].VerificationMode != payrecover.VerificationProviderRetrieved {
			t.Fatalf("unexpected recovery report: %+v", rep)
		}
		replayed, err := payrecover.Run(ctx, workerPool, approval, handler)
		check(t, err)
		if !replayed.AlreadyApplied {
			t.Fatal("expected an audited decision replay")
		}
		assertCounts(t, resID, 1, 4, 1)
		assertFacts(t, resID, 1, 0)
	})

	t.Run("temporaryUnknownProcessingLaggedLookupAndOperatorRecovery", func(t *testing.T) {
		resProc := uuid.NewString()
		accProc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resProc, OrderID: uuid.NewString(), AmountMinor: 3300, Currency: "USD", PaymentToken: "tok_synth_async",
		})
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='processing' AND provider_charge_id IS NOT NULL FROM app.payments WHERE payment_id=$1`, accProc.PaymentID)
		assertFacts(t, resProc, 0, 0)
		assertCounts(t, resProc, 1, 0, 0)

		chargesProc, err := sim.ChargesForReference(ctx, accProc.PaymentID)
		check(t, err)
		check(t, sim.SettleCharge(ctx, chargesProc[0].ID, "succeeded", ""))
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accProc.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, accProc.PaymentID)
		assertCounts(t, resProc, 1, 1, 1)
		assertFacts(t, resProc, 1, 0)

		resLag := uuid.NewString()
		accLag, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resLag, OrderID: uuid.NewString(), AmountMinor: 4400, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		sim.QueueCharge(accLag.PaymentID, paymenttest.ChargeAction{
			VisibleDelay:    time.Hour,
			DropAfterCommit: true,
		})
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, accLag.PaymentID)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accLag.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND not_found_since IS NOT NULL AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, accLag.PaymentID)
		assertFacts(t, resLag, 0, 0)
		assertCounts(t, resLag, 1, 1, 1)

		chargesLag, err := sim.ChargesForReference(ctx, accLag.PaymentID)
		check(t, err)
		check(t, sim.MakeVisible(ctx, chargesLag[0].ID))
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accLag.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=2 FROM app.payments WHERE payment_id=$1`, accLag.PaymentID)
		assertCounts(t, resLag, 1, 2, 1)
		assertFacts(t, resLag, 1, 0)

		resEsc := uuid.NewString()
		orderEsc := uuid.NewString()
		accEsc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resEsc, OrderID: orderEsc, AmountMinor: 5500, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET max_attempts=2 WHERE args @> jsonb_build_object('payment_id', $1::text)`, accEsc.PaymentID)
		check(t, err)
		sim.QueueCharge(accEsc.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
		sim.QueueInquiry(accEsc.PaymentID, paymenttest.InquiryAction{Status: http.StatusServiceUnavailable, ErrorCode: "upstream_down"})
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, accEsc.PaymentID)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accEsc.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT p.status='needs_reconciliation' AND j.state='cancelled'
				FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
				WHERE p.payment_id=$1`, accEsc.PaymentID)
		assertFacts(t, resEsc, 0, 0)

		viewEsc, err := paySvc.GetPayment(ctx, actor, accEsc.PaymentID)
		check(t, err)
		if viewEsc.Status != "under_review" {
			t.Fatalf("expected under_review for needs_reconciliation, got %q", viewEsc.Status)
		}

		chargesEsc, err := sim.ChargesForReference(ctx, accEsc.PaymentID)
		check(t, err)
		opOut, err := opClient.PrepareCharge(provider.ChargeRequest{
			PaymentID: accEsc.PaymentID, ReservationID: resEsc, AmountMinor: 5500, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		if _, err := opOut.Send(ctx); err == nil {
			t.Fatal("read-only operator key unexpectedly succeeded on POST /v1/charges")
		}

		recoverHandler := payrecover.Handler{
			Provider:           workerClient,
			Verify:             opClient.VerifyCharge,
			OnSettledTx:        payworker.RecordFactTx,
			DispatchSettleWait: 10 * time.Millisecond,
		}
		_, err = payrecover.Run(ctx, workerPool, payrecover.Approval{
			ID: uuid.NewString(), PaymentID: accEsc.PaymentID, Action: payrecover.ActionConfirmSucceeded,
			Actor: "ops-pay", Reason: "wrong charge id must fail",
			ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ProviderName: "simpay", ProviderChargeID: chargesLag[0].ID, RequireProviderCheck: true,
		}, recoverHandler)
		if !errors.Is(err, payrecover.ErrIneligible) {
			t.Fatalf("wrong provider_charge_id got %v, want ErrIneligible", err)
		}

		approval := payrecover.Approval{
			ID: uuid.NewString(), PaymentID: accEsc.PaymentID, Action: payrecover.ActionConfirmSucceeded,
			Actor: "ops-pay", Reason: "verified against provider ledger",
			EvidenceRef:    "inc-p34-01",
			ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ProviderName: "simpay", ProviderChargeID: chargesEsc[0].ID, RequireProviderCheck: true,
		}
		gate := cluster.Gate(t, "payments_worker")
		gp, err := postgres.NewWorkerPool(ctx, "payments", gate.Config)
		check(t, err)
		defer gp.Close()
		tc := gp.Config()
		tc.ConnConfig.Tracer = &commitTracer{onCommit: gate.Hold}
		tp, err := pgxpool.NewWithConfig(ctx, tc)
		check(t, err)
		defer tp.Close()
		gateDone := make(chan error, 1)
		go func() {
			_, runErr := payrecover.Run(ctx, tp, approval, recoverHandler)
			gateDone <- runErr
		}()
		gate.Wait(t)
		gate.Drop()
		if err := <-gateDone; !errors.Is(err, payrecover.ErrOutcomeUnknown) {
			t.Fatalf("lost recovery commit got %v, want ErrOutcomeUnknown", err)
		}

		approvalPath := filepath.Join(t.TempDir(), "approval.json")
		approvalRaw, err := json.Marshal(approval)
		check(t, err)
		check(t, os.WriteFile(approvalPath, approvalRaw, 0o600))
		recCfgPath := filepath.Join(t.TempDir(), "recover.json")
		recCfgRaw, err := json.Marshal(map[string]any{
			"Postgres":                 workerCfg,
			"Operator":                 "ops-pay",
			"ApprovalFile":             approvalPath,
			"Provider":                 sim.Config(),
			"OperatorProvider":         sim.OperatorConfig(),
			"DispatchSettleWaitMillis": 10,
		})
		check(t, err)
		check(t, os.WriteFile(recCfgPath, recCfgRaw, 0o600))
		stdout, err := exec.CommandContext(ctx, recoverBin, "-f", recCfgPath).Output()
		check(t, err)
		for _, secret := range []string{sim.APIKey, sim.OperatorAPIKey, "tok_synth_ok"} {
			if strings.Contains(string(stdout), secret) {
				t.Fatalf("payment-recover output leaked %q: %s", secret, stdout)
			}
		}
		var rep payrecover.Report
		check(t, json.Unmarshal(stdout, &rep))
		if !rep.AlreadyApplied || rep.Status != "succeeded" || rep.ProviderChargeID != chargesEsc[0].ID || rep.UncertainSince == nil || rep.OrderID != orderEsc {
			t.Fatalf("unexpected idempotent recovery replay report: %+v", rep)
		}
		assertFacts(t, resEsc, 1, 0)
		var escFactOrder string
		check(t, payAdmin.QueryRow(ctx, `SELECT COALESCE(order_id::text, '') FROM app.payment_facts WHERE payment_id=$1`, accEsc.PaymentID).Scan(&escFactOrder))
		if escFactOrder != orderEsc {
			t.Fatalf("confirm_succeeded payment_facts order_id=%q, want %q", escFactOrder, orderEsc)
		}
	})

	t.Run("guardedIdempotentReplayPayloadDriftAndOperatorActions", func(t *testing.T) {
		liveClient, err := httpprovider.New(sim.Config())
		check(t, err)
		caps := liveClient.Capabilities()

		resPreSendCrash := uuid.NewString()
		accReplay, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resPreSendCrash, OrderID: uuid.NewString(), AmountMinor: 2750, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		preparedOut, err := liveClient.PrepareCharge(provider.ChargeRequest{
			PaymentID: accReplay.PaymentID, ReservationID: resPreSendCrash, AmountMinor: 2750, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.payments
			SET status='dispatching', dedupe_scope=$2, request_sha256=$3, active_attempt_id=$4, dispatch_count=1,
				first_dispatched_at=now() - interval '1 minute', last_dispatched_at=now() - interval '1 minute'
			WHERE payment_id=$1`, accReplay.PaymentID, caps.DedupeScope, preparedOut.RequestSHA256[:], uuid.NewString())
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND not_found_since IS NOT NULL AND inquiry_count=1 AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, accReplay.PaymentID)
		assertCounts(t, resPreSendCrash, 0, 0, 0)
		inqsPreSend, err := sim.InquiriesForReference(ctx, accReplay.PaymentID)
		check(t, err)
		if inqsPreSend != 1 {
			t.Fatalf("expected 1 provider status inquiry before guarded POST, got %d", inqsPreSend)
		}

		_, err = payAdmin.Exec(ctx, `UPDATE app.payments SET not_found_since = now() - interval '1 minute', last_inquired_at = now() - interval '1 minute' WHERE payment_id=$1`, accReplay.PaymentID)
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accReplay.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND inquiry_count=2 AND dispatch_count=1 AND last_error_code='payment_not_found' FROM app.payments WHERE payment_id=$1`, accReplay.PaymentID)
		assertCounts(t, resPreSendCrash, 0, 0, 0)

		sim.QueueCharge(accReplay.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accReplay.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND dispatch_count=2 AND not_found_since IS NULL FROM app.payments WHERE payment_id=$1`, accReplay.PaymentID)
		assertCounts(t, resPreSendCrash, 1, 2, 1)

		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accReplay.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND dispatch_count=2 AND inquiry_count=3 AND evidence_source='provider_inquiry' FROM app.payments WHERE payment_id=$1`, accReplay.PaymentID)
		assertCounts(t, resPreSendCrash, 1, 3, 1)
		assertFacts(t, resPreSendCrash, 1, 0)

		resDrift := uuid.NewString()
		accDrift, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resDrift, OrderID: uuid.NewString(), AmountMinor: 2850, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		badHash := bytes.Repeat([]byte{0x7f}, 32)
		_, err = payAdmin.Exec(ctx, `UPDATE app.payments
			SET status='uncertain', dedupe_scope=$2, request_sha256=$3, dispatch_count=1, inquiry_count=2,
				first_dispatched_at=now() - interval '1 minute', last_dispatched_at=now() - interval '1 minute',
				last_inquired_at=now() - interval '30 seconds', uncertain_since=now() - interval '1 minute',
				not_found_since=now() - interval '1 minute', last_error_code='payment_not_found'
			WHERE payment_id=$1`, accDrift.PaymentID, caps.DedupeScope, badHash)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='needs_reconciliation' AND last_error_code='payment_conflict' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, accDrift.PaymentID)
		assertCounts(t, resDrift, 0, 0, 0)
		assertFacts(t, resDrift, 0, 0)

		resReq := uuid.NewString()
		accReq, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resReq, OrderID: uuid.NewString(), AmountMinor: 3150, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET max_attempts=2 WHERE args @> jsonb_build_object('payment_id', $1::text)`, accReq.PaymentID)
		check(t, err)
		sim.QueueCharge(accReq.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
		sim.QueueInquiry(accReq.PaymentID, paymenttest.InquiryAction{Status: http.StatusServiceUnavailable, ErrorCode: "upstream_down"})
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, accReq.PaymentID)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accReq.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='needs_reconciliation' FROM app.payments WHERE payment_id=$1`, accReq.PaymentID)

		recHandler := payrecover.Handler{
			Provider:           liveClient,
			Verify:             opClient.VerifyCharge,
			OnSettledTx:        payworker.RecordFactTx,
			DispatchSettleWait: 10 * time.Millisecond,
		}
		inspected, err := payrecover.Inspect(ctx, workerPool, accReq.PaymentID, recHandler)
		check(t, err)
		if inspected.ScopeMatches == nil || !*inspected.ScopeMatches || inspected.WithinDedupeWindow == nil || !*inspected.WithinDedupeWindow || inspected.Closed {
			t.Fatalf("unexpected inspect diagnostics: %+v", inspected)
		}
		reqRep, err := payrecover.Run(ctx, workerPool, payrecover.Approval{
			ID: uuid.NewString(), PaymentID: accReq.PaymentID, Action: payrecover.ActionRequeueInquiry,
			Actor: "ops-pay", Reason: "provider inquiry endpoint restored",
			ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2, Budget: 1,
		}, recHandler)
		check(t, err)
		if reqRep.Status != "uncertain" || reqRep.JobState != "available" || reqRep.OperatorRequeues != 1 || reqRep.JobMaxAttempts != 3 {
			t.Fatalf("unexpected requeue_inquiry report: %+v", reqRep)
		}
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=2 FROM app.payments WHERE payment_id=$1`, accReq.PaymentID)
		assertCounts(t, resReq, 1, 2, 1)
		assertFacts(t, resReq, 1, 0)

		resDecRec := uuid.NewString()
		orderDecRec := uuid.NewString()
		accDecRec, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resDecRec, OrderID: orderDecRec, AmountMinor: 3250, Currency: "USD", PaymentToken: "tok_synth_decline",
		})
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET max_attempts=2 WHERE args @> jsonb_build_object('payment_id', $1::text)`, accDecRec.PaymentID)
		check(t, err)
		sim.QueueCharge(accDecRec.PaymentID, paymenttest.ChargeAction{DeclineCode: "card_expired", DropAfterCommit: true})
		sim.QueueInquiry(accDecRec.PaymentID, paymenttest.InquiryAction{Status: http.StatusServiceUnavailable, ErrorCode: "upstream_down"})
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, accDecRec.PaymentID)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accDecRec.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='needs_reconciliation' FROM app.payments WHERE payment_id=$1`, accDecRec.PaymentID)
		declinedCharges, err := sim.ChargesForReference(ctx, accDecRec.PaymentID)
		check(t, err)
		decRep, err := payrecover.Run(ctx, workerPool, payrecover.Approval{
			ID: uuid.NewString(), PaymentID: accDecRec.PaymentID, Action: payrecover.ActionConfirmDeclined,
			Actor: "ops-pay", Reason: "verified terminal decline in provider ledger",
			EvidenceRef:    "inc-p34-dec",
			ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ProviderName: "simpay", ProviderChargeID: declinedCharges[0].ID,
			DeclineCode: "card_expired", RequireProviderCheck: true,
		}, recHandler)
		check(t, err)
		if decRep.Status != "declined" || decRep.EvidenceSource != payworker.EvidenceOperatorVerified || !decRep.Closed || decRep.OrderID != orderDecRec {
			t.Fatalf("unexpected confirm_declined report: %+v", decRep)
		}
		assertFacts(t, resDecRec, 0, 1)
		var decRecFactOrder string
		check(t, payAdmin.QueryRow(ctx, `SELECT COALESCE(order_id::text, '') FROM app.payment_facts WHERE payment_id=$1`, accDecRec.PaymentID).Scan(&decRecFactOrder))
		if decRecFactOrder != orderDecRec {
			t.Fatalf("confirm_declined payment_facts order_id=%q, want %q", decRecFactOrder, orderDecRec)
		}
		assertCounts(t, resDecRec, 1, 2, 0)
		if _, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resDecRec, OrderID: orderDecRec, AmountMinor: 3250, Currency: "USD", PaymentToken: "tok_synth_ok",
		}); !errors.Is(err, svc.ErrConflict) {
			t.Fatalf("new payment on operator-declined reservation got %v, want svc.ErrConflict", err)
		}
		replacement, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: uuid.NewString(), OrderID: orderDecRec, AmountMinor: 3250, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		if replacement.PaymentID == accDecRec.PaymentID {
			t.Fatal("new payment on new reservation reused declined payment_id")
		}
	})

	t.Run("concurrentUserRetryAndZombieWorkerFencing", func(t *testing.T) {
		resRace, orderRace := uuid.NewString(), uuid.NewString()
		idemKey := uuid.NewString()
		acc, _, err := paySvc.StartPayment(ctx, actor, idemKey, svc.StartRequest{
			ReservationID: resRace, OrderID: orderRace, AmountMinor: 6100, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)

		started := make(chan struct{})
		release := make(chan struct{})
		sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{Started: started, Block: release})

		r1 := jobs.NewRegistry()
		r1.SetStopBudget(payworker.DefaultSoftStop, payworker.DefaultDrain)
		jobs.Register(r1, payenqueue.Queue, 1, &payworker.Worker{
			Pool: workerPool, Provider: workerClient, OnSettledTx: payworker.RecordFactTx, CallTimeout: 5 * time.Second,
		})
		w1Ctx, w1Stop := context.WithCancel(ctx)
		w1Done := make(chan error, 1)
		go func() { w1Done <- jobs.Run(w1Ctx, workerPool, r1) }()
		<-started

		sameReplay, outcome, err := paySvc.StartPayment(ctx, actor, idemKey, svc.StartRequest{
			ReservationID: resRace, OrderID: orderRace, AmountMinor: 6100, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		if sameReplay.PaymentID != acc.PaymentID || outcome != "replayed" {
			t.Fatalf("concurrent same-key replay got %+v outcome=%q", sameReplay, outcome)
		}
		if _, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resRace, OrderID: orderRace, AmountMinor: 6100, Currency: "USD", PaymentToken: "tok_synth_ok",
		}); !errors.Is(err, svc.ErrConflict) {
			t.Fatalf("concurrent new-key for same reservation got %v, want ErrConflict", err)
		}
		if _, _, err := paySvc.StartPayment(ctx, actor, idemKey, svc.StartRequest{
			ReservationID: resRace, OrderID: orderRace, AmountMinor: 9999, Currency: "USD", PaymentToken: "tok_synth_ok",
		}); !errors.Is(err, idempotency.ErrMismatch) {
			t.Fatalf("same key with mutated amount got %v, want idempotency.ErrMismatch", err)
		}
		if _, _, err := paySvc.StartPayment(ctx, actor, idemKey, svc.StartRequest{
			ReservationID: resRace, OrderID: uuid.NewString(), AmountMinor: 6100, Currency: "USD", PaymentToken: "tok_synth_ok",
		}); !errors.Is(err, idempotency.ErrMismatch) {
			t.Fatalf("same key with mutated order_id got %v, want idempotency.ErrMismatch", err)
		}

		if _, err := payrecover.Run(ctx, workerPool, payrecover.Approval{
			ID: uuid.NewString(), PaymentID: acc.PaymentID, Action: payrecover.ActionConfirmDeclined,
			Actor: "ops-pay", Reason: "must fail while running",
			EvidenceRef: "inc-running", ExpectedStatus: "dispatching", ExpectedDispatchCount: 1,
			ExpectedJobState: "available", ExpectedJobAttempt: 1, DeclineCode: "cancelled",
		}, payrecover.Handler{Provider: workerClient, DispatchSettleWait: 10 * time.Millisecond}); !errors.Is(err, payrecover.ErrRunning) {
			t.Fatalf("recovery during running job got %v, want ErrRunning", err)
		}

		newAttempt := uuid.NewString()
		_, err = payAdmin.Exec(ctx, `UPDATE app.payments SET active_attempt_id=$2 WHERE payment_id=$1`, acc.PaymentID, newAttempt)
		check(t, err)
		close(release)

		deadline := time.Now().Add(10 * time.Second)
		requeued := false
		for time.Now().Before(deadline) {
			var state string
			check(t, payAdmin.QueryRow(ctx, `SELECT state::text FROM app.river_job WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID).Scan(&state))
			if state == "retryable" || state == "available" {
				requeued = true
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		w1Stop()
		check(t, <-w1Done)
		if !requeued {
			t.Fatal("fenced zombie worker attempt did not return job to retryable/available")
		}

		var stillDispatching bool
		check(t, payAdmin.QueryRow(ctx, `SELECT status='dispatching' AND active_attempt_id=$2 AND provider_charge_id IS NULL FROM app.payments WHERE payment_id=$1`, acc.PaymentID, newAttempt).Scan(&stillDispatching))
		if !stillDispatching {
			t.Fatal("fenced zombie worker overwrote active_attempt_id")
		}
		assertFacts(t, resRace, 0, 0)

		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		assertCounts(t, resRace, 1, 1, 1)
		assertFacts(t, resRace, 1, 0)
	})

	t.Run("guardsForScopeDriftExpiredWindowZeroCapabilityKeyRotationAndLostTx0Commit", func(t *testing.T) {
		logs := logtest.NewCollector(t)

		resScope := uuid.NewString()
		accScope, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resScope, OrderID: uuid.NewString(), AmountMinor: 1100, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		sim.QueueCharge(accScope.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='uncertain' FROM app.payments WHERE payment_id=$1`, accScope.PaymentID)
		otherAcctCfg := sim.Config()
		otherAcctCfg.AccountID = "other-merchant-99"
		otherAcctClient, err := httpprovider.New(otherAcctCfg)
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accScope.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, otherAcctClient, 50*time.Millisecond,
			`SELECT status='needs_reconciliation' AND last_error_code='payment_reconciliation_required' FROM app.payments WHERE payment_id=$1`, accScope.PaymentID)
		assertCounts(t, resScope, 1, 0, 1)

		resZero := uuid.NewString()
		accZero, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resZero, OrderID: uuid.NewString(), AmountMinor: 1200, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		zeroCfg := sim.Config()
		zeroCfg.DisableIdempotency = true
		zeroCfg.DisableLookupByRef = true
		zeroClient, err := httpprovider.New(zeroCfg)
		check(t, err)
		sim.QueueCharge(accZero.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
		runWorkerUntil(t, ctx, payAdmin, workerPool, zeroClient, 50*time.Millisecond,
			`SELECT status='needs_reconciliation' AND dispatch_count=1 AND inquiry_count=0 FROM app.payments WHERE payment_id=$1`, accZero.PaymentID)
		assertCounts(t, resZero, 1, 0, 1)
		assertFacts(t, resZero, 0, 0)

		resExpired := uuid.NewString()
		accExpired, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resExpired, OrderID: uuid.NewString(), AmountMinor: 1300, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		sim.QueueCharge(accExpired.PaymentID, paymenttest.ChargeAction{Status: http.StatusInternalServerError, ErrorCode: "internal"})
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, accExpired.PaymentID)
		_, err = payAdmin.Exec(ctx, `UPDATE app.payments SET uncertain_since = now() - interval '23 hours',
			not_found_since = now() - interval '1 minute', last_inquired_at = now() - interval '30 seconds',
			last_error_code = 'payment_not_found', inquiry_count = 2 WHERE payment_id=$1`, accExpired.PaymentID)
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accExpired.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='needs_reconciliation' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, accExpired.PaymentID)
		assertCounts(t, resExpired, 1, 0, 0)
		assertFacts(t, resExpired, 0, 0)

		resRotate := uuid.NewString()
		accRotate, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resRotate, OrderID: uuid.NewString(), AmountMinor: 1400, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		sim.QueueCharge(accRotate.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='uncertain' FROM app.payments WHERE payment_id=$1`, accRotate.PaymentID)
		rotatedKey := sim.RotateAPIKey(suiteT)
		rotatedClient, err := httpprovider.New(sim.Config())
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accRotate.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, rotatedClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, accRotate.PaymentID)
		assertCounts(t, resRotate, 1, 1, 1)

		resCommitDrop, orderCommitDrop := uuid.NewString(), uuid.NewString()
		commitKey := uuid.NewString()
		gate := cluster.Gate(t, "payments_app")
		gp, err := postgres.NewPool(ctx, "payments", gate.Config)
		check(t, err)
		defer gp.Close()
		tc := gp.Config()
		tc.ConnConfig.Tracer = &commitTracer{onCommit: gate.Hold}
		tp, err := pgxpool.NewWithConfig(ctx, tc)
		check(t, err)
		defer tp.Close()
		gatedSvc, err := svc.New(tp)
		check(t, err)
		doneCommit := make(chan error, 1)
		go func() {
			_, _, runErr := gatedSvc.StartPayment(ctx, actor, commitKey, svc.StartRequest{
				ReservationID: resCommitDrop, OrderID: orderCommitDrop, AmountMinor: 1500, Currency: "USD", PaymentToken: "tok_synth_ok",
			})
			doneCommit <- runErr
		}()
		gate.Wait(t)
		gate.Drop()
		if err := <-doneCommit; !errors.Is(err, postgres.ErrCommitUnknown) {
			t.Fatalf("lost Tx 0 commit got %v, want ErrCommitUnknown", err)
		}
		recovered, outcome, err := paySvc.StartPayment(ctx, actor, commitKey, svc.StartRequest{
			ReservationID: resCommitDrop, OrderID: orderCommitDrop, AmountMinor: 1500, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		if outcome != "replayed" || recovered.PaymentID == "" {
			t.Fatalf("retry after lost Tx 0 commit got %+v outcome=%q", recovered, outcome)
		}

		var leakedInDB bool
		check(t, payAdmin.QueryRow(ctx, `SELECT EXISTS (
			SELECT FROM app.river_job, unnest(errors) AS e
			WHERE e::text LIKE '%tok_synth_%' OR e::text LIKE $1 OR e::text LIKE $2
		) OR EXISTS (
			SELECT FROM app.river_job WHERE args::text LIKE '%tok_synth_%'
		) OR EXISTS (
			SELECT FROM app.request_receipt WHERE intent::text LIKE '%tok_synth_%' OR response::text LIKE '%tok_synth_%'
		)`, "%"+sim.APIKey+"%", "%"+rotatedKey+"%").Scan(&leakedInDB))
		if leakedInDB || strings.Contains(logs.String(), rotatedKey) || strings.Contains(logs.String(), "tok_synth_") {
			t.Fatal("sensitive secret or token leaked into database tables or logs")
		}
	})

	t.Run("expiredRetryAfterLastProviderRefusal", func(t *testing.T) {
		liveClient, err := httpprovider.New(sim.Config())
		check(t, err)
		resID := uuid.NewString()
		acc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resID, OrderID: uuid.NewString(), AmountMinor: 1200, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{Status: http.StatusTooManyRequests})
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET max_attempts=1 WHERE args->>'payment_id'=$1`, acc.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT EXISTS (SELECT FROM app.payments p JOIN app.river_job j ON j.id=p.river_job_id
				WHERE p.payment_id=$1 AND p.status='retryable' AND p.dispatch_count=1
				AND p.uncertain_since IS NULL AND j.state='discarded')`, acc.PaymentID)
		_, err = payAdmin.Exec(ctx, `UPDATE app.payments SET pay_by=now()-interval '1 minute' WHERE payment_id=$1`, acc.PaymentID)
		check(t, err)
		h := payrecover.Handler{Provider: liveClient, OnSettledTx: payworker.RecordFactTx}
		a := payrecover.Approval{
			ID: uuid.NewString(), PaymentID: acc.PaymentID, Action: payrecover.ActionConfirmDeclined,
			Actor: "ops-pay", Reason: "last attempt rate limited", EvidenceRef: "rate-limit", DeclineCode: "expired",
			ExpectedStatus: "retryable", ExpectedDispatchCount: 1, ExpectedJobState: "discarded", ExpectedJobAttempt: 1,
		}
		if _, err := payrecover.Run(ctx, workerPool, a, h); !errors.Is(err, payrecover.ErrIneligible) {
			t.Fatalf("manual disposition after dispatch: %v", err)
		}
		assertFacts(t, resID, 0, 0)
		a.Action, a.DeclineCode, a.Budget = payrecover.ActionRetryPreDispatch, "", 1
		_, err = payrecover.Run(ctx, workerPool, a, h)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT p.status='declined' AND p.decline_code='expired_before_dispatch' AND j.state='completed'
				FROM app.payments p JOIN app.river_job j ON j.id=p.river_job_id WHERE p.payment_id=$1`, acc.PaymentID)
		assertCounts(t, resID, 1, 0, 0)
		assertFacts(t, resID, 0, 1)
	})

	t.Run("edgeCasesAndRegressionGuards", func(t *testing.T) {
		liveClient, err := httpprovider.New(sim.Config())
		check(t, err)
		recHandler := payrecover.Handler{
			Provider:           liveClient,
			Verify:             opClient.VerifyCharge,
			OnSettledTx:        payworker.RecordFactTx,
			CheckAccess:        payworker.CheckFactAccess,
			DispatchSettleWait: 10 * time.Millisecond,
		}
		check(t, payrecover.CheckAccess(ctx, workerPool))
		check(t, payworker.CheckFactAccess(ctx, workerPool))

		if _, _, err := paySvc.StartPayment(ctx, actor, "not-a-uuid", svc.StartRequest{
			ReservationID: uuid.NewString(), OrderID: uuid.NewString(), AmountMinor: 1000, Currency: "USD", PaymentToken: "tok_synth_ok",
		}); !errors.Is(err, svc.ErrInvalid) {
			t.Fatalf("non-UUID key got %v, want ErrInvalid", err)
		}

		resDeadEnd, orderDeadEnd := uuid.NewString(), uuid.NewString()
		accDeadEnd, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resDeadEnd, OrderID: orderDeadEnd, AmountMinor: 1600, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		if _, err := paySvc.GetPayment(ctx, svc.Actor{TenantID: uuid.NewString(), PrincipalID: principalID}, accDeadEnd.PaymentID); !errors.Is(err, svc.ErrNotFound) {
			t.Fatalf("cross-tenant GetPayment got %v, want ErrNotFound", err)
		}
		_, err = payAdmin.Exec(ctx, `UPDATE app.payments SET status='retryable', pay_by = now() - interval '1 minute' WHERE payment_id=$1`, accDeadEnd.PaymentID)
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='discarded', attempt=10, finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accDeadEnd.PaymentID)
		check(t, err)
		deadEndDecisionID := uuid.NewString()
		deadEndRep, err := payrecover.Run(ctx, workerPool, payrecover.Approval{
			ID: deadEndDecisionID, PaymentID: accDeadEnd.PaymentID, Action: payrecover.ActionConfirmDeclined,
			Actor: "ops-pay", Reason: "pre-send discarded past pay_by",
			EvidenceRef: "inc-presend-deadend", ExpectedStatus: "retryable", ExpectedDispatchCount: 0,
			ExpectedInquiryCount: 0, ExpectedJobState: "discarded", ExpectedJobAttempt: 10,
			DeclineCode: "expired_before_dispatch",
		}, recHandler)
		check(t, err)
		if deadEndRep.Status != "declined" || !deadEndRep.Closed {
			t.Fatalf("unexpected pre-send dead-end recovery report: %+v", deadEndRep)
		}
		assertFacts(t, resDeadEnd, 0, 1)
		if _, err := payrecover.Run(ctx, workerPool, payrecover.Approval{
			ID: deadEndDecisionID, PaymentID: accDeadEnd.PaymentID, Action: payrecover.ActionConfirmDeclined,
			Actor: "ops-pay", Reason: "conflicting decision replay",
			EvidenceRef: "inc-presend-deadend", ExpectedStatus: "retryable", ExpectedDispatchCount: 0,
			ExpectedInquiryCount: 0, ExpectedJobState: "discarded", ExpectedJobAttempt: 10,
			DeclineCode: "expired_before_dispatch",
		}, recHandler); !errors.Is(err, payrecover.ErrConflict) {
			t.Fatalf("reusing decision_id with altered reason got %v, want ErrConflict", err)
		}
		if _, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resDeadEnd, OrderID: orderDeadEnd, AmountMinor: 1600, Currency: "USD", PaymentToken: "tok_synth_ok",
		}); !errors.Is(err, svc.ErrConflict) {
			t.Fatalf("second payment on pre-send declined reservation got %v, want svc.ErrConflict", err)
		}
		if _, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: uuid.NewString(), OrderID: orderDeadEnd, AmountMinor: 1600, Currency: "USD", PaymentToken: "tok_synth_ok",
		}); err != nil {
			t.Fatalf("payment on fresh reservation after pre-send dead-end recovery failed: %v", err)
		}

		resRetryPre := uuid.NewString()
		accRetryPre, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resRetryPre, OrderID: uuid.NewString(), AmountMinor: 1700, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.payments SET status='retryable' WHERE payment_id=$1`, accRetryPre.PaymentID)
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='discarded', attempt=3, finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accRetryPre.PaymentID)
		check(t, err)
		retryPreRep, err := payrecover.Run(ctx, workerPool, payrecover.Approval{
			ID: uuid.NewString(), PaymentID: accRetryPre.PaymentID, Action: payrecover.ActionRetryPreDispatch,
			Actor: "ops-pay", Reason: "provider key restored before dispatch",
			ExpectedStatus: "retryable", ExpectedDispatchCount: 0, ExpectedInquiryCount: 0,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 3, Budget: 1,
		}, recHandler)
		check(t, err)
		if retryPreRep.JobState != "available" || retryPreRep.OperatorRequeues != 1 {
			t.Fatalf("unexpected retry_pre_dispatch report: %+v", retryPreRep)
		}
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, accRetryPre.PaymentID)
		assertFacts(t, resRetryPre, 1, 0)

		resProcConflict := uuid.NewString()
		accProcConflict, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resProcConflict, OrderID: uuid.NewString(), AmountMinor: 1800, Currency: "USD", PaymentToken: "tok_synth_async",
		})
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='processing' AND provider_charge_id IS NOT NULL FROM app.payments WHERE payment_id=$1`, accProcConflict.PaymentID)
		chargesProcConflict, err := sim.ChargesForReference(ctx, accProcConflict.PaymentID)
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='cancelled', finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accProcConflict.PaymentID)
		check(t, err)
		if _, err := payrecover.Run(ctx, workerPool, payrecover.Approval{
			ID: uuid.NewString(), PaymentID: accProcConflict.PaymentID, Action: payrecover.ActionConfirmSucceeded,
			Actor: "ops-pay", Reason: "wrong charge id must conflict", EvidenceRef: "inc-wrong-chg",
			ExpectedStatus: "processing", ExpectedDispatchCount: 1, ExpectedInquiryCount: 0,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 1,
			ProviderName: "simpay", ProviderChargeID: "chg_other_999",
		}, recHandler); !errors.Is(err, payrecover.ErrConflict) {
			t.Fatalf("overwriting existing provider_charge_id got %v, want ErrConflict", err)
		}
		decision := payrecover.Approval{
			ID: uuid.NewString(), PaymentID: accProcConflict.PaymentID, Action: payrecover.ActionConfirmDeclined,
			Actor: "ops-pay", Reason: "reported decline while provider is processing", EvidenceRef: "inc-async-dec",
			ExpectedStatus: "processing", ExpectedDispatchCount: 1, ExpectedInquiryCount: 0,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 1, DeclineCode: "async_declined",
		}
		for _, action := range []string{payrecover.ActionConfirmDeclined, payrecover.ActionConfirmSucceeded} {
			t.Run("processing_"+action, func(t *testing.T) {
				a := decision
				a.Action = action
				a.ID = uuid.NewString()
				if action == payrecover.ActionConfirmSucceeded {
					a.ProviderName, a.ProviderChargeID, a.DeclineCode = "simpay", chargesProcConflict[0].ID, ""
				}
				if _, err := payrecover.Run(ctx, workerPool, a, recHandler); !errors.Is(err, payrecover.ErrIneligible) {
					t.Fatalf("unverified %s on a processing charge returned %v", action, err)
				}
				assertFacts(t, resProcConflict, 0, 0)
			})
		}
		decision.RequireProviderCheck = true
		decision.ProviderName, decision.ProviderChargeID = "simpay", chargesProcConflict[0].ID
		if _, err := payrecover.Run(ctx, workerPool, decision, recHandler); !errors.Is(err, payrecover.ErrIneligible) {
			t.Fatalf("processing is not a verified decline: %v", err)
		}
		assertFacts(t, resProcConflict, 0, 0)
		var decisions int
		check(t, payAdmin.QueryRow(ctx, "SELECT count(*) FROM app.payment_recovery WHERE payment_id=$1", decision.PaymentID).Scan(&decisions))
		if decisions != 0 {
			t.Fatalf("unconfirmed decisions persisted: %d", decisions)
		}
		check(t, sim.SettleCharge(ctx, decision.ProviderChargeID, "succeeded", ""))
		decision.Action, decision.DeclineCode = payrecover.ActionConfirmSucceeded, ""
		decision.ID, decision.Reason = uuid.NewString(), "verified after processing"
		confirmed, err := payrecover.Run(ctx, workerPool, decision, recHandler)
		check(t, err)
		if confirmed.Status != "succeeded" {
			t.Fatalf("verified settlement was not recorded: %s", confirmed.Status)
		}
		assertFacts(t, resProcConflict, 1, 0)
		var factChargeID string
		check(t, payAdmin.QueryRow(ctx, `SELECT COALESCE(provider_charge_id, '') FROM app.payment_facts WHERE payment_id=$1`, accProcConflict.PaymentID).Scan(&factChargeID))
		if factChargeID != chargesProcConflict[0].ID {
			t.Fatalf("payment_facts lost provider_charge_id: got %q want %q", factChargeID, chargesProcConflict[0].ID)
		}

		resZeroProc := uuid.NewString()
		accZeroProc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resZeroProc, OrderID: uuid.NewString(), AmountMinor: 1950, Currency: "USD", PaymentToken: "tok_synth_async",
		})
		check(t, err)
		noLookupCfg := sim.Config()
		noLookupCfg.DisableLookupByRef = true
		noLookupCfg.DisableIdempotency = true
		noLookupClient, err := httpprovider.New(noLookupCfg)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, noLookupClient, 50*time.Millisecond,
			`SELECT status='processing' AND provider_charge_id IS NOT NULL FROM app.payments WHERE payment_id=$1`, accZeroProc.PaymentID)
		zeroCharges, err := sim.ChargesForReference(ctx, accZeroProc.PaymentID)
		check(t, err)
		check(t, sim.SettleCharge(ctx, zeroCharges[0].ID, "succeeded", ""))
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accZeroProc.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, noLookupClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, accZeroProc.PaymentID)
		assertFacts(t, resZeroProc, 1, 0)

		resNoLookupReq := uuid.NewString()
		accNoLookupReq, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resNoLookupReq, OrderID: uuid.NewString(), AmountMinor: 2050, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		sim.QueueCharge(accNoLookupReq.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
		runWorkerUntil(t, ctx, payAdmin, workerPool, noLookupClient, 50*time.Millisecond,
			`SELECT status='needs_reconciliation' FROM app.payments WHERE payment_id=$1`, accNoLookupReq.PaymentID)
		if _, err := payrecover.Run(ctx, workerPool, payrecover.Approval{
			ID: uuid.NewString(), PaymentID: accNoLookupReq.PaymentID, Action: payrecover.ActionRequeueInquiry,
			Actor: "ops-pay", Reason: "must fail without LookupByReference",
			ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 0,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 1, Budget: 1,
		}, payrecover.Handler{Provider: noLookupClient, DispatchSettleWait: 10 * time.Millisecond}); !errors.Is(err, payrecover.ErrIneligible) {
			t.Fatalf("requeue_inquiry without LookupByReference got %v, want ErrIneligible", err)
		}

		resPreSend400 := uuid.NewString()
		accPreSend400, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resPreSend400, OrderID: uuid.NewString(), AmountMinor: 2150, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		sim.QueueCharge(accPreSend400.PaymentID, paymenttest.ChargeAction{Status: http.StatusBadRequest, ErrorCode: "invalid_card"})
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='declined' AND evidence_source='pre_send_rejected' AND payment_token IS NULL FROM app.payments WHERE payment_id=$1`, accPreSend400.PaymentID)
		assertFacts(t, resPreSend400, 0, 1)

		resBadJSON := uuid.NewString()
		accBadJSON, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resBadJSON, OrderID: uuid.NewString(), AmountMinor: 2250, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		sim.QueueCharge(accBadJSON.PaymentID, paymenttest.ChargeAction{RawReply: `{"id":""}`})
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND last_error_code='payment_invalid_reply' FROM app.payments WHERE payment_id=$1`, accBadJSON.PaymentID)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accBadJSON.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, accBadJSON.PaymentID)
		assertFacts(t, resBadJSON, 1, 0)

		resMismatch := uuid.NewString()
		accMismatch, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resMismatch, OrderID: uuid.NewString(), AmountMinor: 2350, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		sim.QueueCharge(accMismatch.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
		sim.QueueInquiry(accMismatch.PaymentID, paymenttest.InquiryAction{MismatchAmount: true})
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='uncertain' FROM app.payments WHERE payment_id=$1`, accMismatch.PaymentID)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accMismatch.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='needs_reconciliation' AND last_error_code='payment_conflict' FROM app.payments WHERE payment_id=$1`, accMismatch.PaymentID)
		assertFacts(t, resMismatch, 0, 0)

		resTx2Drop := uuid.NewString()
		accTx2Drop, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resTx2Drop, OrderID: uuid.NewString(), AmountMinor: 2450, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		tx2Gate := cluster.Gate(t, "payments_worker")
		tx2BasePool, err := postgres.NewWorkerPool(ctx, "payments", tx2Gate.Config)
		check(t, err)
		defer tx2BasePool.Close()
		directAddr := net.JoinHostPort(workerPool.Config().ConnConfig.Host, strconv.Itoa(int(workerPool.Config().ConnConfig.Port)))
		var dialMu sync.Mutex
		var dialCount int
		tx2Cfg := tx2BasePool.Config()
		tx2Cfg.MaxConns = 2
		tx2Cfg.ConnConfig.DialFunc = func(dctx context.Context, network, addr string) (net.Conn, error) {
			dialMu.Lock()
			dialCount++
			n := dialCount
			dialMu.Unlock()
			target := addr
			if n > 1 {
				target = directAddr
			}
			var d net.Dialer
			return d.DialContext(dctx, network, target)
		}
		tx2Dropped := make(chan struct{})
		tx2Cfg.ConnConfig.Tracer = &nthCommitTracer{target: 2, onMatch: func() {
			tx2Gate.Hold()
			go func() {
				tx2Gate.Wait(t)
				tx2Gate.Drop()
				close(tx2Dropped)
			}()
		}}
		tx2Pool, err := pgxpool.NewWithConfig(ctx, tx2Cfg)
		check(t, err)
		defer tx2Pool.Close()
		rTx2 := jobs.NewRegistry()
		rTx2.SetStopBudget(payworker.DefaultSoftStop, payworker.DefaultDrain)
		jobs.Register(rTx2, payenqueue.Queue, 1, &payworker.Worker{
			Pool:        tx2Pool,
			Provider:    liveClient,
			OnSettledTx: payworker.RecordFactTx,
			CallTimeout: 2 * time.Second,
		})
		tx2RunCtx, tx2Stop := context.WithCancel(ctx)
		tx2Done := make(chan error, 1)
		go func() { tx2Done <- jobs.Run(tx2RunCtx, workerPool, rTx2) }()
		select {
		case <-tx2Dropped:
		case <-time.After(15 * time.Second):
			tx2Stop()
			if runErr := <-tx2Done; runErr != nil {
				t.Errorf("tx2 worker exit: %v", runErr)
			}
			t.Fatal("Tx 2 commit gate did not trigger")
		}
		tx2Deadline := time.Now().Add(15 * time.Second)
		tx2Verified := false
		for time.Now().Before(tx2Deadline) {
			var ok bool
			check(t, payAdmin.QueryRow(ctx, `SELECT p.status='succeeded' AND j.state='completed' AND j.attempt=1 AND array_length(j.errors, 1) IS NULL
				FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
				WHERE p.payment_id=$1`, accTx2Drop.PaymentID).Scan(&ok))
			if ok {
				tx2Verified = true
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		tx2Stop()
		check(t, <-tx2Done)
		if !tx2Verified {
			t.Fatal("Tx 2 lost commit did not finalize cleanly on attempt 1 without errors")
		}
		assertFacts(t, resTx2Drop, 1, 0)
		assertCounts(t, resTx2Drop, 1, 0, 1)
	})

	t.Run("simulatorDetectsDuplicateChargeWithNewKeyAndAfterWindowExpiry", func(t *testing.T) {
		liveClient, err := httpprovider.New(sim.Config())
		check(t, err)
		resBug := uuid.NewString()
		p1 := uuid.NewString()
		p2 := uuid.NewString()

		out1, err := liveClient.PrepareCharge(provider.ChargeRequest{
			PaymentID: p1, ReservationID: resBug, AmountMinor: 7700, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		res1, err := out1.Send(ctx)
		check(t, err)
		if res1.Status != provider.StatusSucceeded {
			t.Fatalf("first charge failed: %+v", res1)
		}

		out2, err := liveClient.PrepareCharge(provider.ChargeRequest{
			PaymentID: p2, ReservationID: resBug, AmountMinor: 7700, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		res2, err := out2.Send(ctx)
		check(t, err)
		if res2.Status != provider.StatusSucceeded || res2.ProviderChargeID == res1.ProviderChargeID {
			t.Fatalf("simulator masked erroneous second key: res1=%+v res2=%+v", res1, res2)
		}
		assertCounts(t, resBug, 2, 0, 2)

		resExpBug := uuid.NewString()
		p3 := uuid.NewString()
		out3, err := liveClient.PrepareCharge(provider.ChargeRequest{
			PaymentID: p3, ReservationID: resExpBug, AmountMinor: 8800, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		first3, err := out3.Send(ctx)
		check(t, err)
		check(t, sim.ExpireIdempotencyKey(ctx, p3))
		second3, err := out3.Send(ctx)
		check(t, err)
		if second3.ProviderChargeID == first3.ProviderChargeID {
			t.Fatalf("simulator masked expired idempotency key duplicate: %+v", second3)
		}
		assertCounts(t, resExpBug, 2, 0, 2)
	})

	t.Run("reviewDefectRegressions", func(t *testing.T) {
		liveClient, err := httpprovider.New(sim.Config())
		check(t, err)
		caps := liveClient.Capabilities()

		for _, legacy := range []bool{false, true} {
			name := "interruptedPostLagInquiryMustRunGetNotPost"
			if legacy {
				name = "legacyInterruptedInquiryWithStaleNotFound"
			}
			t.Run(name, func(t *testing.T) {
				resID := uuid.NewString()
				acc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
					ReservationID: resID, OrderID: uuid.NewString(), AmountMinor: 4100, Currency: "USD", PaymentToken: "tok_synth_ok",
				})
				check(t, err)
				sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{
					VisibleDelay:    time.Hour,
					DropAfterCommit: true,
				})
				runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
					`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
				_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
				check(t, err)
				runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
					`SELECT status='uncertain' AND not_found_since IS NOT NULL AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, acc.PaymentID)

				_, err = payAdmin.Exec(ctx, `UPDATE app.payments
				SET not_found_since = now() - interval '1 minute',
					last_inquired_at = now() - interval '1 minute',
					last_dispatched_at = now() - interval '1 minute'
				WHERE payment_id=$1`, acc.PaymentID)
				check(t, err)
				charges, err := sim.ChargesForReference(ctx, acc.PaymentID)
				check(t, err)
				check(t, sim.MakeVisible(ctx, charges[0].ID))

				if legacy {
					_, err = payAdmin.Exec(ctx, `UPDATE app.payments
					SET status='reconciling', active_attempt_id=$2, inquiry_count=inquiry_count+1, last_inquired_at=now()
					WHERE payment_id=$1`, acc.PaymentID, uuid.NewString())
					check(t, err)
				} else {
					started := make(chan struct{})
					sim.QueueInquiry(acc.PaymentID, paymenttest.InquiryAction{HoldUntilDisconnect: started})
					configPath := filepath.Join(t.TempDir(), "inquiry.yaml")
					settings, err := json.Marshal(map[string]any{
						"Postgres":                 workerCfg,
						"Provider":                 sim.Config(),
						"DispatchSettleWaitMillis": 50,
					})
					check(t, err)
					check(t, os.WriteFile(configPath, settings, 0o600))
					_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
					check(t, err)
					var logs syncBuffer
					child := exec.CommandContext(ctx, workerBin, "-f", configPath)
					child.Stdout, child.Stderr = &logs, &logs
					check(t, child.Start())
					defer func() {
						if child.ProcessState == nil {
							_ = child.Process.Kill()
							_ = child.Wait()
						}
					}()
					select {
					case <-started:
					case <-time.After(15 * time.Second):
						t.Fatalf("worker never queried provider: %s", logs.String())
					}
					check(t, child.Process.Kill())
					_ = child.Wait()
					var interrupted bool
					check(t, payAdmin.QueryRow(ctx, `SELECT status='reconciling' AND last_error_code IS NULL
					AND active_attempt_id IS NOT NULL AND inquiry_count=2 AND dispatch_count=1
					FROM app.payments WHERE payment_id=$1`, acc.PaymentID).Scan(&interrupted))
					if !interrupted {
						t.Fatal("inquiry was not interrupted between claim and result")
					}
					assertFacts(t, resID, 0, 0)
					assertCounts(t, resID, 1, 2, 1)
					_, err = payAdmin.Exec(ctx, `UPDATE app.river_leader SET expires_at = now() - interval '1 second'`)
					check(t, err)
				}
				_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
				check(t, err)

				runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
					`SELECT status='succeeded' FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
				var dispatchCount, inquiryCount int64
				var evidence string
				check(t, payAdmin.QueryRow(ctx, `SELECT dispatch_count, inquiry_count, evidence_source FROM app.payments WHERE payment_id=$1`, acc.PaymentID).
					Scan(&dispatchCount, &inquiryCount, &evidence))
				if dispatchCount != 1 || evidence != payworker.EvidenceProviderInquiry {
					t.Fatalf("interrupted post-lag inquiry triggered POST: dispatch=%d inquiry=%d evidence=%q", dispatchCount, inquiryCount, evidence)
				}
				if legacy {
					assertCounts(t, resID, 1, 2, 1)
				} else {
					assertCounts(t, resID, 1, 3, 1)
				}
				assertFacts(t, resID, 1, 0)
			})
		}

		t.Run("requeueInquiryNeverSendsPostWhenWorkerDisablesLookupByRef", func(t *testing.T) {
			resID := uuid.NewString()
			acc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
				ReservationID: resID, OrderID: uuid.NewString(), AmountMinor: 4200, Currency: "USD", PaymentToken: "tok_synth_ok",
			})
			check(t, err)
			preparedOut, err := liveClient.PrepareCharge(provider.ChargeRequest{
				PaymentID: acc.PaymentID, ReservationID: resID, AmountMinor: 4200, Currency: "USD", PaymentToken: "tok_synth_ok",
			})
			check(t, err)
			_, err = payAdmin.Exec(ctx, `UPDATE app.payments
				SET status='needs_reconciliation', dedupe_scope=$2, request_sha256=$3, dispatch_count=1,
					first_dispatched_at=now() - interval '1 minute', last_dispatched_at=now() - interval '1 minute',
					uncertain_since=now() - interval '1 minute', last_error_code='payment_reconciliation_required',
					finalized_at=now() - interval '30 seconds'
				WHERE payment_id=$1`, acc.PaymentID, caps.DedupeScope, preparedOut.RequestSHA256[:])
			check(t, err)
			_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='cancelled', attempt=2, max_attempts=10, finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
			check(t, err)

			recRep, err := payrecover.Run(ctx, workerPool, payrecover.Approval{
				ID: uuid.NewString(), PaymentID: acc.PaymentID, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "check provider status only",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 0,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 2, Budget: 1,
			}, payrecover.Handler{Provider: liveClient, DispatchSettleWait: 10 * time.Millisecond})
			check(t, err)
			if recRep.Status != "uncertain" || recRep.JobState != "available" || recRep.JobMaxAttempts != 3 {
				t.Fatalf("unexpected requeue_inquiry report: %+v", recRep)
			}

			noLookupCfg := sim.Config()
			noLookupCfg.DisableLookupByRef = true
			noLookupCfg.DisableIdempotency = false
			noLookupWorker, err := httpprovider.New(noLookupCfg)
			check(t, err)

			runWorkerUntil(t, ctx, payAdmin, workerPool, noLookupWorker, 50*time.Millisecond,
				`SELECT p.status='needs_reconciliation' AND j.state='cancelled'
					FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
					WHERE p.payment_id=$1`, acc.PaymentID)
			assertCounts(t, resID, 0, 0, 0)
			assertFacts(t, resID, 0, 0)

			resKnownID := uuid.NewString()
			accKnown, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
				ReservationID: resKnownID, OrderID: uuid.NewString(), AmountMinor: 4250, Currency: "USD", PaymentToken: "tok_synth_async",
			})
			check(t, err)
			runWorkerUntil(t, ctx, payAdmin, workerPool, noLookupWorker, 50*time.Millisecond,
				`SELECT status='processing' AND provider_charge_id IS NOT NULL FROM app.payments WHERE payment_id=$1`, accKnown.PaymentID)
			knownCharges, err := sim.ChargesForReference(ctx, accKnown.PaymentID)
			check(t, err)
			check(t, sim.SettleCharge(ctx, knownCharges[0].ID, "succeeded", ""))
			_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='cancelled', finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accKnown.PaymentID)
			check(t, err)
			knownRep, err := payrecover.Run(ctx, workerPool, payrecover.Approval{
				ID: uuid.NewString(), PaymentID: accKnown.PaymentID, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "poll known provider charge id",
				ExpectedStatus: "processing", ExpectedDispatchCount: 1, ExpectedInquiryCount: 0,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 1, Budget: 1,
			}, payrecover.Handler{Provider: noLookupWorker, DispatchSettleWait: 10 * time.Millisecond})
			check(t, err)
			if knownRep.Status != "processing" || knownRep.JobState != "available" || knownRep.JobMaxAttempts != 2 {
				t.Fatalf("unexpected known-id requeue_inquiry report: %+v", knownRep)
			}
			runWorkerUntil(t, ctx, payAdmin, workerPool, noLookupWorker, 50*time.Millisecond,
				`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, accKnown.PaymentID)
			assertCounts(t, resKnownID, 1, 1, 1)
			assertFacts(t, resKnownID, 1, 0)

			resSingleInq := uuid.NewString()
			accSingleInq, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
				ReservationID: resSingleInq, OrderID: uuid.NewString(), AmountMinor: 4275, Currency: "USD", PaymentToken: "tok_synth_ok",
			})
			check(t, err)
			outSingleInq, err := liveClient.PrepareCharge(provider.ChargeRequest{
				PaymentID: accSingleInq.PaymentID, ReservationID: resSingleInq, AmountMinor: 4275, Currency: "USD", PaymentToken: "tok_synth_ok",
			})
			check(t, err)
			_, err = payAdmin.Exec(ctx, `UPDATE app.payments
				SET status='needs_reconciliation', dedupe_scope=$2, request_sha256=$3, dispatch_count=1, inquiry_count=2,
					first_dispatched_at=now() - interval '1 minute', last_dispatched_at=now() - interval '1 minute',
					uncertain_since=now() - interval '1 minute', not_found_since=now() - interval '1 minute',
					last_inquired_at=now() - interval '30 seconds', last_error_code='payment_not_found',
					finalized_at=now() - interval '20 seconds'
				WHERE payment_id=$1`, accSingleInq.PaymentID, caps.DedupeScope, outSingleInq.RequestSHA256[:])
			check(t, err)
			_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='cancelled', attempt=2, max_attempts=10, finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accSingleInq.PaymentID)
			check(t, err)
			singleRep, err := payrecover.Run(ctx, workerPool, payrecover.Approval{
				ID: uuid.NewString(), PaymentID: accSingleInq.PaymentID, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "single inquiry check must never escalate to POST",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 2,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 2, Budget: 1,
			}, payrecover.Handler{Provider: liveClient, DispatchSettleWait: 10 * time.Millisecond})
			check(t, err)
			if singleRep.Status != "uncertain" || singleRep.JobState != "available" || singleRep.JobMaxAttempts != 3 || singleRep.NotFoundSince != nil {
				t.Fatalf("unexpected single-inquiry requeue report: %+v", singleRep)
			}
			runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
				`SELECT p.status='needs_reconciliation' AND p.dispatch_count=1 AND p.inquiry_count=3 AND j.state='cancelled'
					FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
					WHERE p.payment_id=$1`, accSingleInq.PaymentID)
			assertCounts(t, resSingleInq, 0, 0, 0)
			inqsSingle, err := sim.InquiriesForReference(ctx, accSingleInq.PaymentID)
			check(t, err)
			if inqsSingle != 1 {
				t.Fatalf("expected exactly 1 provider status inquiry after requeue_inquiry, got %d", inqsSingle)
			}
			assertFacts(t, resSingleInq, 0, 0)
		})

		t.Run("unrelatedReceiptTableLockReturns503AndLeavesNoState", func(t *testing.T) {
			srv, err := payapp.Mount(local.Config{
				Profile:       "local",
				ListenOn:      "127.0.0.1:18091",
				TimeoutMillis: 2000,
				MaxBytes:      4096,
				MaxConcurrent: 16,
			}, paySvc, actor)
			check(t, err)
			t.Cleanup(srv.Routes.Stop)
			mounted, err := rest.NewServerless(srv.Routes)
			check(t, err)

			var beforeJobs int
			check(t, payAdmin.QueryRow(ctx, `SELECT count(*) FROM app.river_job`).Scan(&beforeJobs))

			locker, err := pgx.Connect(ctx, cluster.AdminDSN("payments"))
			check(t, err)
			defer locker.Close(t.Context())
			lockTx, err := locker.Begin(ctx)
			check(t, err)
			defer func() { _ = lockTx.Rollback(t.Context()) }()
			_, err = lockTx.Exec(ctx, `LOCK TABLE app.request_receipt IN EXCLUSIVE MODE`)
			check(t, err)

			resID := uuid.NewString()
			idemKey := uuid.NewString()
			payload, err := json.Marshal(map[string]any{
				"reservation_id": resID,
				"order_id":       uuid.NewString(),
				"amount_minor":   4300,
				"currency":       "USD",
				"payment_token":  "tok_synth_ok",
			})
			check(t, err)
			req := httptest.NewRequest(http.MethodPost, "/v1/payments", bytes.NewReader(payload))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", `"`+idemKey+`"`)
			rec := httptest.NewRecorder()
			mounted.Serve(rec, req)
			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("unrelated receipt lock status=%d body=%s, want 503", rec.Code, rec.Body.String())
			}

			var receipts, payments, afterJobs, orphanJobs int
			check(t, payAdmin.QueryRow(ctx, `SELECT
				(SELECT count(*) FROM app.request_receipt WHERE idempotency_key=$1),
				(SELECT count(*) FROM app.payments WHERE reservation_id=$2),
				(SELECT count(*) FROM app.river_job),
				(SELECT count(*) FROM app.river_job j
					WHERE NOT EXISTS (SELECT 1 FROM app.payments p WHERE j.args @> jsonb_build_object('payment_id', p.payment_id::text)))`,
				idemKey, resID).Scan(&receipts, &payments, &afterJobs, &orphanJobs))
			if receipts != 0 || payments != 0 || afterJobs != beforeJobs || orphanJobs != 0 {
				t.Fatalf("failed locked request left state: receipts=%d payments=%d beforeJobs=%d afterJobs=%d orphanJobs=%d",
					receipts, payments, beforeJobs, afterJobs, orphanJobs)
			}

			check(t, lockTx.Rollback(ctx))

			req2 := httptest.NewRequest(http.MethodPost, "/v1/payments", bytes.NewReader(payload))
			req2.Header.Set("Content-Type", "application/json")
			req2.Header.Set("Idempotency-Key", `"`+idemKey+`"`)
			rec2 := httptest.NewRecorder()
			mounted.Serve(rec2, req2)
			if rec2.Code != http.StatusAccepted {
				t.Fatalf("retry after lock release status=%d body=%s, want 202", rec2.Code, rec2.Body.String())
			}
		})

		t.Run("realHTTPTimeoutAfterCommitAndExpiredPayByReconcilesSucceeded", func(t *testing.T) {
			resID := uuid.NewString()
			orderID := uuid.NewString()
			acc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
				ReservationID: resID, OrderID: orderID, AmountMinor: 4900, Currency: "USD", PaymentToken: "tok_synth_ok",
			})
			check(t, err)

			committed := make(chan struct{})
			sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{
				Committed:        committed,
				DelayAfterCommit: 5 * time.Second,
			})

			shortProv := sim.Config()
			shortProv.RequestTimeoutMillis = 300
			shortWorkerCfgPath := filepath.Join(t.TempDir(), "worker-short.yaml")
			shortWorkerBytes, err := json.Marshal(map[string]any{
				"Postgres":                 workerCfg,
				"Provider":                 shortProv,
				"DispatchSettleWaitMillis": 50,
			})
			check(t, err)
			check(t, os.WriteFile(shortWorkerCfgPath, shortWorkerBytes, 0o600))

			var w1Buf syncBuffer
			w1 := exec.Command(workerBin, "-f", shortWorkerCfgPath)
			w1.Stdout = &w1Buf
			w1.Stderr = &w1Buf
			check(t, w1.Start())
			t.Cleanup(func() {
				if w1.Process != nil {
					_ = w1.Process.Kill()
					_ = w1.Wait()
				}
			})

			select {
			case <-committed:
			case <-time.After(15 * time.Second):
				t.Fatalf("provider did not commit delayed charge; worker logs:\n%s", w1Buf.String())
			}

			timeoutDeadline := time.Now().Add(10 * time.Second)
			observedTimeout := false
			for time.Now().Before(timeoutDeadline) {
				var ok bool
				check(t, payAdmin.QueryRow(ctx, `SELECT status='uncertain' AND provider_charge_id IS NULL AND last_error_code='payment_unconfirmed' AND dispatch_count=1
					FROM app.payments WHERE payment_id=$1`, acc.PaymentID).Scan(&ok))
				if ok {
					observedTimeout = true
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			check(t, w1.Process.Kill())
			_ = w1.Wait()
			if !observedTimeout {
				t.Fatalf("worker did not record real HTTP client timeout as uncertain; logs:\n%s", w1Buf.String())
			}
			assertCounts(t, resID, 1, 0, 1)
			assertFacts(t, resID, 0, 0)

			_, err = payAdmin.Exec(ctx, `UPDATE app.payments SET pay_by = now() - interval '1 minute' WHERE payment_id=$1`, acc.PaymentID)
			check(t, err)
			_, err = payAdmin.Exec(ctx, `UPDATE app.river_leader SET expires_at = now() - interval '1 second'`)
			check(t, err)
			_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
			check(t, err)

			normalWorkerCfgPath := filepath.Join(t.TempDir(), "worker-normal.yaml")
			normalWorkerBytes, err := json.Marshal(map[string]any{
				"Postgres":                 workerCfg,
				"Provider":                 sim.Config(),
				"DispatchSettleWaitMillis": 50,
			})
			check(t, err)
			check(t, os.WriteFile(normalWorkerCfgPath, normalWorkerBytes, 0o600))
			var w2Buf syncBuffer
			w2 := exec.Command(workerBin, "-f", normalWorkerCfgPath)
			w2.Stdout = &w2Buf
			w2.Stderr = &w2Buf
			check(t, w2.Start())
			defer func() {
				_ = w2.Process.Kill()
				_ = w2.Wait()
			}()

			reconcileDeadline := time.Now().Add(15 * time.Second)
			reconciled := false
			for time.Now().Before(reconcileDeadline) {
				var ok bool
				check(t, payAdmin.QueryRow(ctx, `SELECT status='succeeded' AND evidence_source='provider_inquiry' AND dispatch_count=1 AND inquiry_count=1 AND payment_token IS NULL
					FROM app.payments WHERE payment_id=$1`, acc.PaymentID).Scan(&ok))
				if ok {
					reconciled = true
					break
				}
				time.Sleep(25 * time.Millisecond)
			}
			if !reconciled {
				t.Fatalf("expired pay_by payment after real HTTP timeout did not reconcile to succeeded; worker2 logs:\n%s", w2Buf.String())
			}
			assertCounts(t, resID, 1, 1, 1)
			assertFacts(t, resID, 1, 0)
		})
	})

	t.Run("decisionHistoryOrderDistinctFieldsReplayAndConflict", func(t *testing.T) {
		liveClient, err := httpprovider.New(sim.Config())
		check(t, err)
		recHandler := payrecover.Handler{Provider: liveClient, OnSettledTx: payworker.RecordFactTx}

		resID, orderID := uuid.NewString(), uuid.NewString()
		acc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resID, OrderID: orderID, AmountMinor: 1900, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)

		emptyRep, err := payrecover.Inspect(ctx, workerPool, acc.PaymentID, recHandler)
		check(t, err)
		if emptyRep.Decisions != nil || emptyRep.OperatorRequeues != 0 {
			t.Fatalf("expected empty decision history, got %+v", emptyRep)
		}

		_, err = payAdmin.Exec(ctx, `UPDATE app.payments SET status='retryable' WHERE payment_id=$1`, acc.PaymentID)
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='discarded', attempt=2, finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
		check(t, err)

		firstApp := payrecover.Approval{
			ID: uuid.NewString(), PaymentID: acc.PaymentID, Action: payrecover.ActionRetryPreDispatch,
			Actor: "ops-first", Reason: "restore gateway credentials",
			ExpectedStatus: "retryable", ExpectedDispatchCount: 0, ExpectedInquiryCount: 0,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 1,
		}
		firstRep, err := payrecover.Run(ctx, workerPool, firstApp, recHandler)
		check(t, err)
		if firstRep.OperatorRequeues != 1 || len(firstRep.Decisions) != 1 ||
			firstRep.Decisions[0].DecisionID != firstApp.ID ||
			firstRep.Decisions[0].Actor != firstApp.Actor ||
			firstRep.Decisions[0].Reason != firstApp.Reason {
			t.Fatalf("unexpected first payment decision report: %+v", firstRep)
		}
		firstReplay, err := payrecover.Run(ctx, workerPool, firstApp, recHandler)
		check(t, err)
		if !firstReplay.AlreadyApplied || firstReplay.OperatorRequeues != 1 || len(firstReplay.Decisions) != 1 {
			t.Fatalf("unexpected first payment replay report: %+v", firstReplay)
		}
		swappedFirst := firstApp
		swappedFirst.Actor, swappedFirst.Reason = firstApp.Reason, firstApp.Actor
		if _, err := payrecover.Run(ctx, workerPool, swappedFirst, recHandler); !errors.Is(err, payrecover.ErrConflict) {
			t.Fatalf("swapped actor/reason on first payment replay returned %v, want ErrConflict", err)
		}

		_, err = payAdmin.Exec(ctx, `UPDATE app.payments SET status='retryable', pay_by = now() - interval '1 minute' WHERE payment_id=$1`, acc.PaymentID)
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='discarded', attempt=3, finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
		check(t, err)

		secondApp := payrecover.Approval{
			ID: uuid.NewString(), PaymentID: acc.PaymentID, Action: payrecover.ActionConfirmDeclined,
			Actor: "ops-second", Reason: "expired before dispatch",
			EvidenceRef: "inc-history-2", ExpectedStatus: "retryable",
			ExpectedDispatchCount: 0, ExpectedInquiryCount: 0,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 3,
			DeclineCode: "expired_before_dispatch",
		}
		secondRep, err := payrecover.Run(ctx, workerPool, secondApp, recHandler)
		check(t, err)
		if secondRep.Status != "declined" || secondRep.OperatorRequeues != 1 || len(secondRep.Decisions) != 2 {
			t.Fatalf("unexpected second payment decision report: %+v", secondRep)
		}

		inspected, err := payrecover.Inspect(ctx, workerPool, acc.PaymentID, recHandler)
		check(t, err)
		if len(inspected.Decisions) != 2 || inspected.OperatorRequeues != 1 {
			t.Fatalf("unexpected multi-decision payment inspect report: %+v", inspected)
		}
		if inspected.Decisions[0].DecisionID != firstApp.ID || inspected.Decisions[0].Actor != "ops-first" || inspected.Decisions[0].Reason != "restore gateway credentials" ||
			inspected.Decisions[1].DecisionID != secondApp.ID || inspected.Decisions[1].Actor != "ops-second" || inspected.Decisions[1].Reason != "expired before dispatch" ||
			inspected.Decisions[1].EvidenceRef != "inc-history-2" || inspected.Decisions[1].DeclineCode != "expired_before_dispatch" ||
			inspected.Decisions[1].DecidedAt.Before(inspected.Decisions[0].DecidedAt) {
			t.Fatalf("payment decision history fields or order mismatch: %+v", inspected.Decisions)
		}

		secondReplay, err := payrecover.Run(ctx, workerPool, secondApp, recHandler)
		check(t, err)
		if !secondReplay.AlreadyApplied || secondReplay.OperatorRequeues != 1 || len(secondReplay.Decisions) != 2 {
			t.Fatalf("unexpected second payment replay report: %+v", secondReplay)
		}
		swappedSecond := secondApp
		swappedSecond.Actor, swappedSecond.Reason = secondApp.Reason, secondApp.Actor
		if _, err := payrecover.Run(ctx, workerPool, swappedSecond, recHandler); !errors.Is(err, payrecover.ErrConflict) {
			t.Fatalf("swapped actor/reason on second payment replay returned %v, want ErrConflict", err)
		}
	})

	t.Run("recoveryReplaySettledTransitionProviderRedactionAndInterrupt", func(t *testing.T) {
		const providerMarker = "private-payment-provider-response-marker"
		liveClient, err := httpprovider.New(sim.Config())
		check(t, err)
		recHandler := payrecover.Handler{
			Provider:           liveClient,
			Verify:             opClient.VerifyCharge,
			OnSettledTx:        payworker.RecordFactTx,
			CheckAccess:        payworker.CheckFactAccess,
			DispatchSettleWait: 10 * time.Millisecond,
		}

		resID, orderID := uuid.NewString(), uuid.NewString()
		acc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resID, OrderID: orderID, AmountMinor: 3750, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET max_attempts=2 WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
		check(t, err)
		sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
		sim.QueueInquiry(acc.PaymentID, paymenttest.InquiryAction{Status: http.StatusServiceUnavailable, ErrorCode: "upstream_down"})
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
		check(t, err)
		runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
			`SELECT p.status='needs_reconciliation' AND j.state='cancelled'
				FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
				WHERE p.payment_id=$1`, acc.PaymentID)
		charges, err := sim.ChargesForReference(ctx, acc.PaymentID)
		check(t, err)
		if len(charges) != 1 {
			t.Fatalf("expected 1 charge, got %d", len(charges))
		}

		if _, err := payrecover.Run(ctx, workerPool, payrecover.Approval{
			ID: uuid.NewString(), PaymentID: acc.PaymentID, Action: payrecover.ActionConfirmSucceeded,
			Actor: "ops-pay", Reason: "unverified new success must fail", EvidenceRef: "inc-unverified",
			ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ProviderName: "simpay", ProviderChargeID: charges[0].ID, RequireProviderCheck: false,
		}, recHandler); !errors.Is(err, payrecover.ErrIneligible) {
			t.Fatalf("unverified new transition to succeeded got %v, want ErrIneligible", err)
		}
		assertFacts(t, resID, 0, 0)
		assertCounts(t, resID, 1, 1, 1)

		confirmApp := payrecover.Approval{
			ID: uuid.NewString(), PaymentID: acc.PaymentID, Action: payrecover.ActionConfirmSucceeded,
			Actor: "ops-pay", Reason: "verified new transition to succeeded", EvidenceRef: "inc-verified",
			ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ProviderName: "simpay", ProviderChargeID: charges[0].ID, RequireProviderCheck: true,
		}
		dir := t.TempDir()
		approvalPath := filepath.Join(dir, "approval.json")
		approvalRaw, err := json.Marshal(confirmApp)
		check(t, err)
		check(t, os.WriteFile(approvalPath, approvalRaw, 0o600))

		failProvider := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"` + providerMarker + `"}`))
		}))
		defer failProvider.Close()
		failCAPath := filepath.Join(dir, "fail_ca.crt")
		check(t, os.WriteFile(failCAPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: failProvider.Certificate().Raw}), 0o600))
		failKeyPath := filepath.Join(dir, "fail_key")
		check(t, os.WriteFile(failKeyPath, []byte("op-secret-"+providerMarker+"\n"), 0o600))
		badCfgPath := filepath.Join(dir, "bad-provider.json")
		badCfgRaw, err := json.Marshal(map[string]any{
			"Postgres":     workerCfg,
			"Operator":     "ops-pay",
			"ApprovalFile": approvalPath,
			"Provider":     sim.Config(),
			"OperatorProvider": map[string]any{
				"BaseURL":    failProvider.URL,
				"AccountID":  sim.AccountID,
				"APIKeyFile": failKeyPath,
				"CAFile":     failCAPath,
			},
			"DispatchSettleWaitMillis": 10,
		})
		check(t, err)
		check(t, os.WriteFile(badCfgPath, badCfgRaw, 0o600))

		var stdout, stderr bytes.Buffer
		failCmd := exec.CommandContext(ctx, recoverBin, "-f", badCfgPath)
		failCmd.Stdout, failCmd.Stderr = &stdout, &stderr
		failErr := failCmd.Run()
		if failErr == nil || failCmd.ProcessState == nil || failCmd.ProcessState.ExitCode() != 1 || stdout.Len() != 0 ||
			strings.TrimSpace(stderr.String()) != payrecover.ErrUnavailable.Error() ||
			strings.Contains(stderr.String(), providerMarker) {
			t.Fatalf("failing payment provider binary: err=%v stdout=%q stderr=%q", failErr, stdout.String(), stderr.String())
		}

		blockStarted := make(chan struct{})
		blockRelease := make(chan struct{})
		blockingProvider := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(blockStarted)
			select {
			case <-blockRelease:
			case <-r.Context().Done():
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer blockingProvider.Close()
		defer close(blockRelease)
		blockCAPath := filepath.Join(dir, "block_ca.crt")
		check(t, os.WriteFile(blockCAPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: blockingProvider.Certificate().Raw}), 0o600))
		blockCfgPath := filepath.Join(dir, "block-provider.json")
		blockCfgRaw, err := json.Marshal(map[string]any{
			"Postgres":     workerCfg,
			"Operator":     "ops-pay",
			"ApprovalFile": approvalPath,
			"Provider":     sim.Config(),
			"OperatorProvider": map[string]any{
				"BaseURL":    blockingProvider.URL,
				"AccountID":  sim.AccountID,
				"APIKeyFile": failKeyPath,
				"CAFile":     blockCAPath,
			},
			"DispatchSettleWaitMillis": 10,
		})
		check(t, err)
		check(t, os.WriteFile(blockCfgPath, blockCfgRaw, 0o600))

		stdout.Reset()
		stderr.Reset()
		intCmd := exec.CommandContext(ctx, recoverBin, "-f", blockCfgPath)
		intCmd.Stdout, intCmd.Stderr = &stdout, &stderr
		check(t, intCmd.Start())
		select {
		case <-blockStarted:
		case <-time.After(5 * time.Second):
			_ = intCmd.Process.Kill()
			_ = intCmd.Wait()
			t.Fatalf("payment-recover did not reach blocking provider; stderr=%q", stderr.String())
		}
		check(t, intCmd.Process.Signal(syscall.SIGTERM))
		intErr := intCmd.Wait()
		if intErr == nil || intCmd.ProcessState == nil || intCmd.ProcessState.ExitCode() != 1 || stdout.Len() != 0 ||
			strings.TrimSpace(stderr.String()) != payrecover.ErrUnavailable.Error() ||
			strings.Contains(stderr.String(), "Got signal") || strings.Contains(stderr.String(), "shutting down...") {
			t.Fatalf("interrupted payment-recover: err=%v stdout=%q stderr=%q", intErr, stdout.String(), stderr.String())
		}
		var decisionsAfterInterrupt int
		check(t, payAdmin.QueryRow(ctx, `SELECT count(*) FROM app.payment_recovery WHERE payment_id=$1`, acc.PaymentID).Scan(&decisionsAfterInterrupt))
		if decisionsAfterInterrupt != 0 {
			t.Fatalf("interrupted payment recovery persisted %d decisions", decisionsAfterInterrupt)
		}
		assertFacts(t, resID, 0, 0)

		okCfgPath := filepath.Join(dir, "ok.json")
		okCfgRaw, err := json.Marshal(map[string]any{
			"Postgres":                 workerCfg,
			"Operator":                 "ops-pay",
			"ApprovalFile":             approvalPath,
			"Provider":                 sim.Config(),
			"OperatorProvider":         sim.OperatorConfig(),
			"DispatchSettleWaitMillis": 10,
		})
		check(t, err)
		check(t, os.WriteFile(okCfgPath, okCfgRaw, 0o600))

		stdout.Reset()
		stderr.Reset()
		okCmd := exec.CommandContext(ctx, recoverBin, "-f", okCfgPath)
		okCmd.Stdout, okCmd.Stderr = &stdout, &stderr
		check(t, okCmd.Run())
		if stderr.Len() != 0 {
			t.Fatalf("successful payment-recover emitted stderr: %q", stderr.String())
		}
		var transitioned payrecover.Report
		check(t, json.Unmarshal(stdout.Bytes(), &transitioned))
		if transitioned.AlreadyApplied || transitioned.Status != "succeeded" || transitioned.ProviderChargeID != charges[0].ID {
			t.Fatalf("unexpected new transition report: %+v", transitioned)
		}
		assertFacts(t, resID, 1, 0)
		assertCounts(t, resID, 1, 2, 1)

		offlineHandler := recHandler
		offlineHandler.Verify = func(context.Context, string, string) (provider.VerifiedCharge, error) {
			t.Fatal("Verify must not be called when replaying an already committed decision_id")
			return provider.VerifiedCharge{}, nil
		}
		replayed, err := payrecover.Run(ctx, workerPool, confirmApp, offlineHandler)
		check(t, err)
		if !replayed.AlreadyApplied || replayed.Status != "succeeded" || len(replayed.Decisions) != 1 {
			t.Fatalf("unexpected repeated decision report: %+v", replayed)
		}

		mutatedPath := filepath.Join(dir, "mutated.json")
		mutatedApp := confirmApp
		mutatedApp.Reason = "different reason with same decision_id"
		mutatedRaw, err := json.Marshal(mutatedApp)
		check(t, err)
		check(t, os.WriteFile(mutatedPath, mutatedRaw, 0o600))
		mutatedCfgPath := filepath.Join(dir, "mutated-cfg.json")
		mutatedCfgRaw, err := json.Marshal(map[string]any{
			"Postgres":                 workerCfg,
			"Operator":                 "ops-pay",
			"ApprovalFile":             mutatedPath,
			"Provider":                 sim.Config(),
			"OperatorProvider":         sim.OperatorConfig(),
			"DispatchSettleWaitMillis": 10,
		})
		check(t, err)
		check(t, os.WriteFile(mutatedCfgPath, mutatedCfgRaw, 0o600))
		stdout.Reset()
		stderr.Reset()
		conflictCmd := exec.CommandContext(ctx, recoverBin, "-f", mutatedCfgPath)
		conflictCmd.Stdout, conflictCmd.Stderr = &stdout, &stderr
		conflictErr := conflictCmd.Run()
		if conflictErr == nil || conflictCmd.ProcessState == nil || conflictCmd.ProcessState.ExitCode() != 1 || stdout.Len() != 0 ||
			strings.TrimSpace(stderr.String()) != payrecover.ErrConflict.Error() {
			t.Fatalf("modified same decision_id binary: err=%v stdout=%q stderr=%q", conflictErr, stdout.String(), stderr.String())
		}

		alreadySettledSame, err := payrecover.Run(ctx, workerPool, payrecover.Approval{
			ID: uuid.NewString(), PaymentID: acc.PaymentID, Action: payrecover.ActionConfirmSucceeded,
			Actor: "ops-pay", Reason: "new approval on already settled payment", EvidenceRef: "inc-settled-check",
			ExpectedStatus: "succeeded", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ProviderName: "simpay", ProviderChargeID: charges[0].ID, RequireProviderCheck: false,
		}, offlineHandler)
		check(t, err)
		if !alreadySettledSame.AlreadyApplied || alreadySettledSame.Status != "succeeded" || len(alreadySettledSame.Decisions) != 1 {
			t.Fatalf("unexpected new approval on already settled payment: %+v", alreadySettledSame)
		}

		if _, err := payrecover.Run(ctx, workerPool, payrecover.Approval{
			ID: uuid.NewString(), PaymentID: acc.PaymentID, Action: payrecover.ActionConfirmSucceeded,
			Actor: "ops-pay", Reason: "conflicting charge id on settled payment", EvidenceRef: "inc-settled-conflict",
			ExpectedStatus: "succeeded", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ProviderName: "simpay", ProviderChargeID: "chg_other_conflict", RequireProviderCheck: false,
		}, offlineHandler); !errors.Is(err, payrecover.ErrConflict) {
			t.Fatalf("conflicting charge on settled payment got %v, want ErrConflict", err)
		}

		var decisionRows int
		check(t, payAdmin.QueryRow(ctx, `SELECT count(*) FROM app.payment_recovery WHERE payment_id=$1`, acc.PaymentID).Scan(&decisionRows))
		if decisionRows != 1 {
			t.Fatalf("expected 1 payment_recovery row after replay and settled checks, got %d", decisionRows)
		}
		assertFacts(t, resID, 1, 0)
		assertCounts(t, resID, 1, 2, 1)
	})

	t.Run("recordFactTxNullMatrixUTCAndIdempotentReplay", func(t *testing.T) {
		plus3 := time.FixedZone("UTC+3", 3*3600)
		insertPaymentRow := func(tb *testing.T, resID string, orderID *string) string {
			tb.Helper()
			payID := uuid.NewString()
			_, err := payAdmin.Exec(ctx, `INSERT INTO app.payments
				(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency, pay_by, status)
				VALUES ($1, $2, $3, $4, $5, 1250, 'USD', now() + interval '1 hour', 'pending')`,
				payID, tenantID, principalID, resID, orderID)
			check(tb, err)
			return payID
		}
		record := func(tb *testing.T, o payworker.Outcome) {
			tb.Helper()
			tx, err := workerPool.Begin(ctx)
			check(tb, err)
			defer func() { _ = tx.Rollback(ctx) }()
			check(tb, payworker.RecordFactTx(ctx, tx, o))
			check(tb, tx.Commit(ctx))
		}
		type factRow struct {
			eventID          string
			tenantID         string
			orderID          *string
			outcome          string
			providerName     *string
			providerChargeID *string
			declineCode      *string
			evidenceSource   string
			decidedAt        time.Time
		}
		readFact := func(tb *testing.T, payID string) (int, factRow) {
			tb.Helper()
			var count int
			check(tb, payAdmin.QueryRow(ctx, `SELECT count(*) FROM app.payment_facts WHERE payment_id=$1`, payID).Scan(&count))
			var row factRow
			check(tb, payAdmin.QueryRow(ctx, `SELECT event_id::text, tenant_id::text, order_id::text, outcome,
				provider_name, provider_charge_id, decline_code, evidence_source, decided_at
				FROM app.payment_facts WHERE payment_id=$1`, payID).Scan(
				&row.eventID, &row.tenantID, &row.orderID, &row.outcome,
				&row.providerName, &row.providerChargeID, &row.declineCode, &row.evidenceSource, &row.decidedAt))
			return count, row
		}

		orderSucc := uuid.NewString()
		resSucc := uuid.NewString()
		paySucc := insertPaymentRow(t, resSucc, &orderSucc)
		decidedSucc := time.Date(2026, 12, 23, 14, 15, 16, 123456000, plus3)
		evSucc := uuid.NewString()
		record(t, payworker.Outcome{
			EventID:          evSucc,
			TenantID:         tenantID,
			PaymentID:        paySucc,
			ReservationID:    resSucc,
			OrderID:          orderSucc,
			Status:           provider.StatusSucceeded,
			ProviderName:     "simpay",
			ProviderChargeID: "chg_fact_succ",
			EvidenceSource:   payworker.EvidenceProviderDirect,
			DecidedAt:        decidedSucc,
		})
		record(t, payworker.Outcome{
			EventID:        uuid.NewString(),
			TenantID:       tenantID,
			PaymentID:      paySucc,
			ReservationID:  resSucc,
			OrderID:        orderSucc,
			Status:         provider.StatusDeclined,
			DeclineCode:    "duplicate_ignored",
			EvidenceSource: payworker.EvidenceOperatorAsserted,
			DecidedAt:      decidedSucc.Add(time.Minute),
		})
		count, gotSucc := readFact(t, paySucc)
		if count != 1 || gotSucc.eventID != evSucc || gotSucc.tenantID != tenantID ||
			gotSucc.orderID == nil || *gotSucc.orderID != orderSucc ||
			gotSucc.outcome != "succeeded" ||
			gotSucc.providerName == nil || *gotSucc.providerName != "simpay" ||
			gotSucc.providerChargeID == nil || *gotSucc.providerChargeID != "chg_fact_succ" ||
			gotSucc.declineCode != nil ||
			gotSucc.evidenceSource != payworker.EvidenceProviderDirect ||
			!gotSucc.decidedAt.UTC().Equal(decidedSucc.UTC()) {
			t.Fatalf("unexpected succeeded fact after replay: count=%d row=%+v", count, gotSucc)
		}

		resNulls := uuid.NewString()
		payNulls := insertPaymentRow(t, resNulls, nil)
		decidedNulls := time.Date(2026, 12, 23, 15, 16, 17, 654321000, plus3)
		evNulls := uuid.NewString()
		record(t, payworker.Outcome{
			EventID:        evNulls,
			TenantID:       tenantID,
			PaymentID:      payNulls,
			ReservationID:  resNulls,
			Status:         provider.StatusDeclined,
			DeclineCode:    "expired_before_dispatch",
			EvidenceSource: payworker.EvidencePreSendRejected,
			DecidedAt:      decidedNulls,
		})
		count, gotNulls := readFact(t, payNulls)
		if count != 1 || gotNulls.eventID != evNulls || gotNulls.tenantID != tenantID ||
			gotNulls.orderID != nil || gotNulls.outcome != "declined" ||
			gotNulls.providerName != nil || gotNulls.providerChargeID != nil ||
			gotNulls.declineCode == nil || *gotNulls.declineCode != "expired_before_dispatch" ||
			gotNulls.evidenceSource != payworker.EvidencePreSendRejected ||
			!gotNulls.decidedAt.UTC().Equal(decidedNulls.UTC()) {
			t.Fatalf("unexpected declined NULL-optional fact: count=%d row=%+v", count, gotNulls)
		}

		orderDecl := uuid.NewString()
		resDecl := uuid.NewString()
		payDecl := insertPaymentRow(t, resDecl, &orderDecl)
		decidedDecl := time.Date(2026, 12, 23, 16, 17, 18, 111222000, plus3)
		evDecl := uuid.NewString()
		record(t, payworker.Outcome{
			EventID:          evDecl,
			TenantID:         tenantID,
			PaymentID:        payDecl,
			ReservationID:    resDecl,
			OrderID:          orderDecl,
			Status:           provider.StatusDeclined,
			ProviderName:     "simpay",
			ProviderChargeID: "chg_fact_decl",
			DeclineCode:      "insufficient_funds",
			EvidenceSource:   payworker.EvidenceProviderInquiry,
			DecidedAt:        decidedDecl,
		})
		count, gotDecl := readFact(t, payDecl)
		if count != 1 || gotDecl.eventID != evDecl || gotDecl.tenantID != tenantID ||
			gotDecl.orderID == nil || *gotDecl.orderID != orderDecl ||
			gotDecl.outcome != "declined" ||
			gotDecl.providerName == nil || *gotDecl.providerName != "simpay" ||
			gotDecl.providerChargeID == nil || *gotDecl.providerChargeID != "chg_fact_decl" ||
			gotDecl.declineCode == nil || *gotDecl.declineCode != "insufficient_funds" ||
			gotDecl.evidenceSource != payworker.EvidenceProviderInquiry ||
			!gotDecl.decidedAt.UTC().Equal(decidedDecl.UTC()) {
			t.Fatalf("unexpected declined populated-optional fact: count=%d row=%+v", count, gotDecl)
		}
	})

	t.Run("preSendPrecisionLostInquiryBoundariesAndTelemetryRedaction", func(t *testing.T) {
		t.Run("confirmedPreSendDialAndTLSKeepRetryableEvenWithoutLookup", func(t *testing.T) {
			closedSrv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
			closedURL := closedSrv.URL
			closedSrv.Close()

			closedCfg := sim.Config()
			closedCfg.BaseURL = closedURL
			closedCfg.DisableLookupByRef = true
			closedCfg.DisableIdempotency = true
			closedClient, err := httpprovider.New(closedCfg)
			check(t, err)
			t.Cleanup(closedClient.CloseIdleConnections)

			untrustedCfg := sim.Config()
			untrustedCfg.CAFile = ""
			untrustedCfg.DisableLookupByRef = true
			untrustedCfg.DisableIdempotency = true
			untrustedClient, err := httpprovider.New(untrustedCfg)
			check(t, err)
			t.Cleanup(untrustedClient.CloseIdleConnections)

			validNoLookupCfg := sim.Config()
			validNoLookupCfg.DisableLookupByRef = true
			validNoLookupCfg.DisableIdempotency = true
			validNoLookupClient, err := httpprovider.New(validNoLookupCfg)
			check(t, err)
			t.Cleanup(validNoLookupClient.CloseIdleConnections)

			for _, tc := range []struct {
				name   string
				client *httpprovider.Client
			}{
				{name: "dial_refused", client: closedClient},
				{name: "untrusted_tls", client: untrustedClient},
			} {
				t.Run(tc.name, func(t *testing.T) {
					resID := uuid.NewString()
					acc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
						ReservationID: resID, OrderID: uuid.NewString(), AmountMinor: 2600, Currency: "USD", PaymentToken: "tok_synth_ok",
					})
					check(t, err)
					runWorkerUntil(t, ctx, payAdmin, workerPool, tc.client, 50*time.Millisecond,
						`SELECT p.status='retryable' AND p.uncertain_since IS NULL AND p.last_error_code='payment_provider_unavailable'
							AND j.state IN ('retryable', 'available') AND j.attempt >= 1
							FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
							WHERE p.payment_id=$1`, acc.PaymentID)
					assertCounts(t, resID, 0, 0, 0)
					assertFacts(t, resID, 0, 0)

					_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
					check(t, err)
					runWorkerUntil(t, ctx, payAdmin, workerPool, validNoLookupClient, 50*time.Millisecond,
						`SELECT status='succeeded' AND evidence_source='provider_direct' AND uncertain_since IS NULL AND payment_token IS NULL
							FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
					assertCounts(t, resID, 1, 0, 1)
					assertFacts(t, resID, 1, 0)
				})
			}

			resAlreadyUncertain := uuid.NewString()
			accUnc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
				ReservationID: resAlreadyUncertain, OrderID: uuid.NewString(), AmountMinor: 2650, Currency: "USD", PaymentToken: "tok_synth_ok",
			})
			check(t, err)
			liveClient, err := httpprovider.New(sim.Config())
			check(t, err)
			t.Cleanup(liveClient.CloseIdleConnections)
			prepared, err := liveClient.PrepareCharge(provider.ChargeRequest{
				PaymentID: accUnc.PaymentID, ReservationID: resAlreadyUncertain, AmountMinor: 2650, Currency: "USD", PaymentToken: "tok_synth_ok",
			})
			check(t, err)
			closedSameScopeCfg := sim.Config()
			closedSameScopeCfg.BaseURL = closedURL
			closedSameScopeClient, err := httpprovider.New(closedSameScopeCfg)
			check(t, err)
			t.Cleanup(closedSameScopeClient.CloseIdleConnections)
			_, err = payAdmin.Exec(ctx, `UPDATE app.payments
				SET status='uncertain', dedupe_scope=$2, request_sha256=$3, dispatch_count=1, inquiry_count=2,
					first_dispatched_at=now() - interval '2 minutes', last_dispatched_at=now() - interval '2 minutes',
					uncertain_since=now() - interval '2 minutes', not_found_since=now() - interval '2 minutes',
					last_inquired_at=now() - interval '30 seconds', last_error_code='payment_not_found'
				WHERE payment_id=$1`, accUnc.PaymentID, closedSameScopeClient.Capabilities().DedupeScope, prepared.RequestSHA256[:])
			check(t, err)
			runWorkerUntil(t, ctx, payAdmin, workerPool, closedSameScopeClient, 50*time.Millisecond,
				`SELECT status='uncertain' AND uncertain_since IS NOT NULL AND dispatch_count=2 AND last_error_code='payment_provider_unavailable'
					FROM app.payments WHERE payment_id=$1`, accUnc.PaymentID)
			assertFacts(t, resAlreadyUncertain, 0, 0)
			_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='cancelled', finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accUnc.PaymentID)
			check(t, err)
		})

		t.Run("lostInquiryReplyDoesNotProveAbsenceAndLaterReconciles", func(t *testing.T) {
			shortCfg := sim.Config()
			shortCfg.RequestTimeoutMillis = 250
			shortClient, err := httpprovider.New(shortCfg)
			check(t, err)
			t.Cleanup(shortClient.CloseIdleConnections)
			liveClient, err := httpprovider.New(sim.Config())
			check(t, err)
			t.Cleanup(liveClient.CloseIdleConnections)

			resID := uuid.NewString()
			acc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
				ReservationID: resID, OrderID: uuid.NewString(), AmountMinor: 3100, Currency: "USD", PaymentToken: "tok_synth_ok",
			})
			check(t, err)
			sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
			inqReached := make(chan struct{})
			sim.QueueInquiry(acc.PaymentID, paymenttest.InquiryAction{HoldUntilDisconnect: inqReached})

			runWorkerUntil(t, ctx, payAdmin, workerPool, shortClient, 50*time.Millisecond,
				`SELECT status='uncertain' AND dispatch_count=1 AND inquiry_count=0 FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
			assertCounts(t, resID, 1, 0, 1)
			assertFacts(t, resID, 0, 0)

			_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
			check(t, err)
			runWorkerUntil(t, ctx, payAdmin, workerPool, shortClient, 50*time.Millisecond,
				`SELECT status='uncertain' AND dispatch_count=1 AND inquiry_count=1 AND not_found_since IS NULL AND last_error_code='payment_provider_unavailable'
					FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
			select {
			case <-inqReached:
			default:
				t.Fatal("inquiry never reached provider before timeout")
			}
			assertCounts(t, resID, 1, 1, 1)
			assertFacts(t, resID, 0, 0)

			_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
			check(t, err)
			runWorkerUntil(t, ctx, payAdmin, workerPool, liveClient, 50*time.Millisecond,
				`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=2 AND evidence_source='provider_inquiry'
					FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
			assertCounts(t, resID, 1, 2, 1)
			assertFacts(t, resID, 1, 0)
		})

		t.Run("expiredPayByAndZeroIdempotencyWindowBlockUnsafeAutoReplay", func(t *testing.T) {
			liveClient, err := httpprovider.New(sim.Config())
			check(t, err)
			t.Cleanup(liveClient.CloseIdleConnections)

			zeroWindowCfg := sim.Config()
			zeroWindowCfg.DisableIdempotency = true
			zeroWindowCfg.DisableLookupByRef = false
			zeroWindowClient, err := httpprovider.New(zeroWindowCfg)
			check(t, err)
			t.Cleanup(zeroWindowClient.CloseIdleConnections)

			for _, tc := range []struct {
				name        string
				client      *httpprovider.Client
				expirePayBy bool
			}{
				{name: "expired_pay_by_post_lag_not_found", client: liveClient, expirePayBy: true},
				{name: "zero_idempotency_window_post_lag_not_found", client: zeroWindowClient, expirePayBy: false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					resID := uuid.NewString()
					acc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
						ReservationID: resID, OrderID: uuid.NewString(), AmountMinor: 3400, Currency: "USD", PaymentToken: "tok_synth_ok",
					})
					check(t, err)
					prepared, err := tc.client.PrepareCharge(provider.ChargeRequest{
						PaymentID: acc.PaymentID, ReservationID: resID, AmountMinor: 3400, Currency: "USD", PaymentToken: "tok_synth_ok",
					})
					check(t, err)
					payByExpr := "pay_by"
					if tc.expirePayBy {
						payByExpr = "now() - interval '1 minute'"
					}
					_, err = payAdmin.Exec(ctx, `UPDATE app.payments
						SET status='uncertain', dedupe_scope=$2, request_sha256=$3, dispatch_count=1, inquiry_count=2,
							first_dispatched_at=now() - interval '2 minutes', last_dispatched_at=now() - interval '2 minutes',
							uncertain_since=now() - interval '2 minutes', not_found_since=now() - interval '2 minutes',
							last_inquired_at=now() - interval '30 seconds', last_error_code='payment_not_found',
							pay_by=`+payByExpr+`
						WHERE payment_id=$1`, acc.PaymentID, tc.client.Capabilities().DedupeScope, prepared.RequestSHA256[:])
					check(t, err)

					runWorkerUntil(t, ctx, payAdmin, workerPool, tc.client, 50*time.Millisecond,
						`SELECT p.status='needs_reconciliation' AND p.dispatch_count=1 AND p.last_error_code='payment_reconciliation_required'
							AND j.state='cancelled'
							FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
							WHERE p.payment_id=$1`, acc.PaymentID)
					assertCounts(t, resID, 0, 0, 0)
					assertFacts(t, resID, 0, 0)

					rep, err := payrecover.Inspect(ctx, workerPool, acc.PaymentID, payrecover.Handler{Provider: tc.client})
					check(t, err)
					if rep.Status != "needs_reconciliation" || !rep.HadUncertain || rep.Closed || rep.WithinPayWindow == tc.expirePayBy {
						t.Fatalf("unexpected inspect report for %s: %+v", tc.name, rep)
					}
				})
			}
		})

		t.Run("currencyMismatchOnInquiryEscalatesWithoutEmittingFact", func(t *testing.T) {
			resID := uuid.NewString()
			acc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
				ReservationID: resID, OrderID: uuid.NewString(), AmountMinor: 3900, Currency: "USD", PaymentToken: "tok_synth_ok",
			})
			check(t, err)

			mismatchSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					panic(http.ErrAbortHandler)
				}
				_, _ = w.Write([]byte(`{"charges":[{"id":"chg-eur-1","merchant_ref":"` + acc.PaymentID + `","amount_minor":3900,"currency":"EUR","status":"succeeded"}]}`))
			}))
			t.Cleanup(mismatchSrv.Close)
			dir := t.TempDir()
			caPath := filepath.Join(dir, "ca.crt")
			keyPath := filepath.Join(dir, "api.key")
			check(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: mismatchSrv.Certificate().Raw}), 0o600))
			check(t, os.WriteFile(keyPath, []byte("currency-mismatch-secret\n"), 0o600))
			mismatchClient, err := httpprovider.New(httpprovider.Config{
				BaseURL: mismatchSrv.URL, AccountID: "merchant-01", APIKeyFile: keyPath, CAFile: caPath,
			})
			check(t, err)
			t.Cleanup(mismatchClient.CloseIdleConnections)

			runWorkerUntil(t, ctx, payAdmin, workerPool, mismatchClient, 50*time.Millisecond,
				`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
			_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
			check(t, err)
			runWorkerUntil(t, ctx, payAdmin, workerPool, mismatchClient, 50*time.Millisecond,
				`SELECT p.status='needs_reconciliation' AND p.last_error_code='payment_conflict' AND j.state='cancelled'
					FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
					WHERE p.payment_id=$1`, acc.PaymentID)
			assertFacts(t, resID, 0, 0)
		})

		t.Run("telemetryLogsErrorsAndReportsRedactCanaries", func(t *testing.T) {
			const (
				tokenCanary = "tok_synth_otel"
				keyCanary   = "test-otel-marker"
				bodyCanary  = "raw-body-otel-marker"
			)
			logs := logtest.NewCollector(t)
			rec := tracetest.NewSpanRecorder()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
			prevTP := otel.GetTracerProvider()
			otel.SetTracerProvider(tp)
			t.Cleanup(func() {
				otel.SetTracerProvider(prevTP)
				_ = tp.Shutdown(context.Background())
			})

			resID := uuid.NewString()
			acc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
				ReservationID: resID, OrderID: uuid.NewString(), AmountMinor: 4700, Currency: "USD", PaymentToken: tokenCanary,
			})
			check(t, err)

			var postAttempts atomic.Int32
			canarySrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					postAttempts.Add(1)
					w.WriteHeader(http.StatusInternalServerError)
					_, _ = w.Write([]byte(`{"error":"` + bodyCanary + `","token":"` + tokenCanary + `"}`))
					return
				}
				_, _ = w.Write([]byte(`{"charges":[{"id":"chg-canary-ok","merchant_ref":"` + acc.PaymentID + `","amount_minor":4700,"currency":"USD","status":"succeeded"}]}`))
			}))
			t.Cleanup(canarySrv.Close)
			dir := t.TempDir()
			caPath := filepath.Join(dir, "ca.crt")
			keyPath := filepath.Join(dir, "api.key")
			check(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: canarySrv.Certificate().Raw}), 0o600))
			check(t, os.WriteFile(keyPath, []byte(keyCanary+"\n"), 0o600))
			canaryClient, err := httpprovider.New(httpprovider.Config{
				BaseURL: canarySrv.URL, AccountID: "merchant-01", APIKeyFile: keyPath, CAFile: caPath,
			})
			check(t, err)
			t.Cleanup(canaryClient.CloseIdleConnections)

			runWorkerUntil(t, ctx, payAdmin, workerPool, canaryClient, 50*time.Millisecond,
				`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
			uncertainRep, err := payrecover.Inspect(ctx, workerPool, acc.PaymentID, payrecover.Handler{Provider: canaryClient})
			check(t, err)
			if uncertainRep.Status != "uncertain" || uncertainRep.LastErrorCode != "payment_unconfirmed" {
				t.Fatalf("unexpected uncertain inspect report: %+v", uncertainRep)
			}
			uncertainRepJSON, err := json.Marshal(uncertainRep)
			check(t, err)
			_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
			check(t, err)
			runWorkerUntil(t, ctx, payAdmin, workerPool, canaryClient, 50*time.Millisecond,
				`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=1 AND payment_token IS NULL FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
			if postAttempts.Load() != 1 {
				t.Fatalf("expected 1 POST attempt, got %d", postAttempts.Load())
			}
			assertFacts(t, resID, 1, 0)

			rep, err := payrecover.Inspect(ctx, workerPool, acc.PaymentID, payrecover.Handler{Provider: canaryClient})
			check(t, err)
			repJSON, err := json.Marshal(rep)
			check(t, err)

			logText := logs.String()
			if !strings.Contains(logText, "payment_unconfirmed") {
				t.Fatalf("expected payment_unconfirmed in worker logs, got %q", logText)
			}
			endedSpans := rec.Ended()
			if len(endedSpans) == 0 {
				t.Fatal("expected recorded telemetry spans during payment reconciliation")
			}
			var spanDump strings.Builder
			for _, sp := range endedSpans {
				spanDump.WriteString(sp.Name())
				spanDump.WriteString(sp.Status().Description)
				for _, attr := range sp.Attributes() {
					spanDump.WriteString(string(attr.Key))
					spanDump.WriteString(attr.Value.String())
				}
				for _, ev := range sp.Events() {
					spanDump.WriteString(ev.Name)
					for _, attr := range ev.Attributes {
						spanDump.WriteString(string(attr.Key))
						spanDump.WriteString(attr.Value.String())
					}
				}
			}

			var dbLeaked bool
			check(t, payAdmin.QueryRow(ctx, `SELECT EXISTS (
				SELECT FROM app.river_job, unnest(errors) AS e
				WHERE e::text LIKE $1 OR e::text LIKE $2 OR e::text LIKE $3
			) OR EXISTS (
				SELECT FROM app.river_job
				WHERE args::text LIKE $1 OR metadata::text LIKE $1 OR args::text LIKE $2 OR metadata::text LIKE $2
			)`, "%"+tokenCanary+"%", "%"+keyCanary+"%", "%"+bodyCanary+"%").Scan(&dbLeaked))
			if dbLeaked {
				t.Fatal("canary leaked into app.river_job")
			}

			for surface, content := range map[string]string{
				"logs":             logText,
				"spans":            spanDump.String(),
				"uncertain_report": string(uncertainRepJSON),
				"final_report":     string(repJSON),
			} {
				for _, secret := range []string{tokenCanary, keyCanary, bodyCanary} {
					if strings.Contains(content, secret) {
						t.Fatalf("canary %q leaked into %s", secret, surface)
					}
				}
			}
		})
	})
}

func TestPaymentSchemaUpgradeAndVariantABoundary(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	verifySQL, err := os.ReadFile("../verify.sql")
	check(t, err)
	mig001, err := os.ReadFile("../migrations/00001_river.sql")
	check(t, err)

	stage1 := t.TempDir()
	check(t, os.MkdirAll(filepath.Join(stage1, "migrations"), 0o750))
	check(t, os.WriteFile(filepath.Join(stage1, "migrations", "00001_river.sql"), mig001, 0o600))
	check(t, os.WriteFile(filepath.Join(stage1, "verify.sql"), []byte("SELECT true;\n"), 0o600))

	t.Run("compatibleUpgradePreservesDeclinedHistoryAndRejectsOldPartialIndex", func(t *testing.T) {
		c := pgtest.Start(t)
		c.Prepare(t, "payments", "app,worker")
		if out, err := c.MigrationFrom(t, "..", stage1, "payments").CombinedOutput(); err != nil {
			t.Fatalf("stage1 migrate failed: %v\n%s", err, out)
		}
		admin, err := pgx.Connect(ctx, c.AdminDSN("payments"))
		check(t, err)
		defer admin.Close(t.Context())

		var ok bool
		check(t, admin.QueryRow(ctx, string(verifySQL)).Scan(&ok))
		if ok {
			t.Fatal("verify.sql accepted 00001-only schema with partial index")
		}
		workerPool, err := postgres.NewWorkerPool(ctx, "payments", c.Config("payments_worker"))
		check(t, err)
		defer workerPool.Close()
		if payworker.CheckAccess(ctx, workerPool) == nil {
			t.Error("worker accepted a schema without payments.order_id")
		}
		if payworker.CheckFactAccess(ctx, workerPool) == nil {
			t.Error("worker accepted a schema without fact correlation columns")
		}

		_, err = admin.Exec(ctx, `CREATE UNIQUE INDEX payments_reservation_unique_idx ON app.payments (tenant_id, reservation_id) WHERE status <> 'declined'`)
		check(t, err)
		check(t, admin.QueryRow(ctx, string(verifySQL)).Scan(&ok))
		if ok {
			t.Fatal("verify.sql accepted partial index bearing target name")
		}
		_, err = admin.Exec(ctx, `DROP INDEX app.payments_reservation_unique_idx`)
		check(t, err)

		tenantID := uuid.NewString()
		principalID := uuid.NewString()
		resID := uuid.NewString()
		payID := uuid.NewString()
		evID := uuid.NewString()
		_, err = admin.Exec(ctx, `INSERT INTO app.payments
			(payment_id, tenant_id, principal_id, reservation_id, amount_minor, currency, pay_by, status, decline_code, evidence_source, outcome_event_id, finalized_at)
			VALUES ($1, $2, $3, $4, 1500, 'USD', now() + interval '1 hour', 'declined', 'insufficient_funds', 'provider_direct', $5, now())`,
			payID, tenantID, principalID, resID, evID)
		check(t, err)
		_, err = admin.Exec(ctx, `INSERT INTO app.payment_facts
			(event_id, payment_id, reservation_id, outcome, decline_code, evidence_source)
			VALUES ($1, $2, $3, 'declined', 'insufficient_funds', 'provider_direct')`,
			evID, payID, resID)
		check(t, err)
		legacyKey := uuid.NewString()
		_, err = admin.Exec(ctx, `INSERT INTO app.request_receipt
			(tenant_id, principal_id, operation, idempotency_key, comparison_version, intent, response_version, http_status, response)
			VALUES ($1, $2, 'payment.start', $3, 1,
				jsonb_build_object('reservation_id', $4::uuid, 'amount_minor', 1500, 'currency', 'USD'), 1, 202,
				jsonb_build_object('payment_id', $5::uuid, 'reservation_id', $4::uuid, 'status', 'pending'))`,
			tenantID, principalID, legacyKey, resID, payID)
		check(t, err)

		if out, err := c.Migration(t, "..", "payments").CombinedOutput(); err != nil {
			t.Fatalf("compatible upgrade failed: %v\n%s", err, out)
		}
		check(t, admin.QueryRow(ctx, string(verifySQL)).Scan(&ok))
		if !ok {
			t.Fatal("verify.sql returned false after compatible upgrade")
		}

		for _, badIndex := range []struct {
			name string
			ddl  string
		}{
			{
				name: "partial_predicate_rejected",
				ddl:  `CREATE UNIQUE INDEX payments_reservation_unique_idx ON app.payments (tenant_id, reservation_id) WHERE status <> 'declined'`,
			},
			{
				name: "wrong_keys_rejected",
				ddl:  `CREATE UNIQUE INDEX payments_reservation_unique_idx ON app.payments (reservation_id)`,
			},
			{
				name: "non_unique_rejected",
				ddl:  `CREATE INDEX payments_reservation_unique_idx ON app.payments (tenant_id, reservation_id)`,
			},
		} {
			_, err = admin.Exec(ctx, `DROP INDEX app.payments_reservation_unique_idx`)
			check(t, err)
			_, err = admin.Exec(ctx, badIndex.ddl)
			check(t, err)
			check(t, admin.QueryRow(ctx, string(verifySQL)).Scan(&ok))
			if ok {
				t.Fatalf("verify.sql accepted invalid index variant %s", badIndex.name)
			}
		}
		_, err = admin.Exec(ctx, `DROP INDEX app.payments_reservation_unique_idx`)
		check(t, err)
		_, err = admin.Exec(ctx, `CREATE UNIQUE INDEX payments_reservation_unique_idx ON app.payments (tenant_id, reservation_id)`)
		check(t, err)
		check(t, admin.QueryRow(ctx, string(verifySQL)).Scan(&ok))
		if !ok {
			t.Fatal("verify.sql failed after restoring valid unconditional unique index")
		}

		check(t, payworker.CheckAccess(ctx, workerPool))
		check(t, payworker.CheckFactAccess(ctx, workerPool))
		var preservedStatus string
		var preservedFactOutcome string
		var legacyFactTenant *string
		check(t, admin.QueryRow(ctx, `SELECT status FROM app.payments WHERE payment_id=$1`, payID).Scan(&preservedStatus))
		check(t, admin.QueryRow(ctx, `SELECT outcome, tenant_id::text FROM app.payment_facts WHERE event_id=$1`, evID).Scan(&preservedFactOutcome, &legacyFactTenant))
		if preservedStatus != "declined" || preservedFactOutcome != "declined" || legacyFactTenant != nil {
			t.Fatalf("upgrade altered historical data: status=%q fact=%q tenant=%v", preservedStatus, preservedFactOutcome, legacyFactTenant)
		}

		appPool, err := postgres.NewPool(ctx, "payments", c.Config("payments_app"))
		check(t, err)
		defer appPool.Close()
		upgradedSvc, err := svc.New(appPool)
		check(t, err)
		legacy, outcome, err := upgradedSvc.StartPayment(ctx, svc.Actor{TenantID: tenantID, PrincipalID: principalID}, legacyKey, svc.StartRequest{
			ReservationID: resID, AmountMinor: 1500, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		if outcome != idempotency.OutcomeReplayed || legacy.PaymentID != payID || legacy.OrderID != "" || legacy.Status != "pending" {
			t.Fatalf("legacy payment receipt changed: %+v (%s)", legacy, outcome)
		}
		if _, _, err := upgradedSvc.StartPayment(ctx, svc.Actor{TenantID: tenantID, PrincipalID: principalID}, uuid.NewString(), svc.StartRequest{
			ReservationID: resID, OrderID: uuid.NewString(), AmountMinor: 1500, Currency: "USD", PaymentToken: "tok_synth_ok",
		}); !errors.Is(err, svc.ErrConflict) {
			t.Fatalf("second payment on legacy declined reservation after upgrade got %v, want svc.ErrConflict", err)
		}
	})

	t.Run("incompatibleLegacyDuplicatesFailClosedWithoutDataLoss", func(t *testing.T) {
		c := pgtest.Start(t)
		c.Prepare(t, "payments", "app,worker")
		if out, err := c.MigrationFrom(t, "..", stage1, "payments").CombinedOutput(); err != nil {
			t.Fatalf("stage1 migrate failed: %v\n%s", err, out)
		}
		admin, err := pgx.Connect(ctx, c.AdminDSN("payments"))
		check(t, err)
		defer admin.Close(t.Context())

		tenantID := uuid.NewString()
		principalID := uuid.NewString()
		resID := uuid.NewString()
		pay1, pay2 := uuid.NewString(), uuid.NewString()
		ev1, ev2 := uuid.NewString(), uuid.NewString()
		_, err = admin.Exec(ctx, `INSERT INTO app.payments
			(payment_id, tenant_id, principal_id, reservation_id, amount_minor, currency, pay_by, status, decline_code, evidence_source, outcome_event_id, finalized_at)
			VALUES ($1, $2, $3, $4, 1500, 'USD', now() + interval '1 hour', 'declined', 'insufficient_funds', 'provider_direct', $5, now())`,
			pay1, tenantID, principalID, resID, ev1)
		check(t, err)
		_, err = admin.Exec(ctx, `INSERT INTO app.payments
			(payment_id, tenant_id, principal_id, reservation_id, amount_minor, currency, pay_by, status, provider_name, provider_charge_id, evidence_source, outcome_event_id, finalized_at)
			VALUES ($1, $2, $3, $4, 1500, 'USD', now() + interval '1 hour', 'succeeded', 'simpay', 'chg_legacy_2', 'provider_direct', $5, now())`,
			pay2, tenantID, principalID, resID, ev2)
		check(t, err)
		_, err = admin.Exec(ctx, `INSERT INTO app.payment_facts
			(event_id, payment_id, reservation_id, outcome, decline_code, evidence_source)
			VALUES ($1, $2, $3, 'declined', 'insufficient_funds', 'provider_direct')`,
			ev1, pay1, resID)
		check(t, err)
		_, err = admin.Exec(ctx, `INSERT INTO app.payment_facts
			(event_id, payment_id, reservation_id, outcome, provider_name, provider_charge_id, evidence_source)
			VALUES ($1, $2, $3, 'succeeded', 'simpay', 'chg_legacy_2', 'provider_direct')`,
			ev2, pay2, resID)
		check(t, err)

		if out, err := c.Migration(t, "..", "payments").CombinedOutput(); err == nil {
			t.Fatalf("upgrade unexpectedly succeeded with legacy duplicate payments:\n%s", out)
		}

		var paymentRows, factRows int
		check(t, admin.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM app.payments WHERE tenant_id=$1 AND reservation_id=$2),
			(SELECT count(*) FROM app.payment_facts WHERE reservation_id=$2)`,
			tenantID, resID).Scan(&paymentRows, &factRows))
		if paymentRows != 2 || factRows != 2 {
			t.Fatalf("failed upgrade deleted or modified historical records: payments=%d facts=%d", paymentRows, factRows)
		}
		var ok bool
		check(t, admin.QueryRow(ctx, string(verifySQL)).Scan(&ok))
		if ok {
			t.Fatal("verify.sql passed despite invalid unique index after failed upgrade")
		}
	})
}
