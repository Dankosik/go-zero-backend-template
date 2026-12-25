//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/httpprovider"
	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/examples/payments/provider"
	payrecover "example.com/backend/examples/payments/recover"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/internal/platform/runtime/safelog/safelogtest"
	"example.com/backend/tests/fixtures/paymenttest"
	"example.com/backend/tests/fixtures/probe"
)

func (s *paymentSuite) testNewPaymentRequiresOrder(t *testing.T) {
	ctx := t.Context()
	resID, key := uuid.New().String(), uuid.New().String()
	_, _, err := s.paySvc.StartPayment(ctx, s.actor, key, svc.StartRequest{
		ReservationID: resID, AmountMinor: 1200, Currency: "USD", PaymentToken: "tok_synth_ok",
	})
	if !errors.Is(err, svc.ErrInvalid) {
		t.Errorf("new payment without an order: %v", err)
	}
	var clean bool
	check(t, s.payAdmin.QueryRow(ctx, `SELECT
		NOT EXISTS (SELECT FROM app.payments WHERE reservation_id=$1)
		AND NOT EXISTS (SELECT FROM app.request_receipt WHERE idempotency_key=$2)`, resID, key).Scan(&clean))
	if !clean {
		t.Fatal("payment or receipt created without an order")
	}
}

func (s *paymentSuite) testLostReplyAfterCommitAndProcessRestart(t *testing.T) {
	ctx := t.Context()
	resID := uuid.New().String()
	orderID := uuid.New().String()
	idemKey := uuid.New().String()

	apiAddr1 := freePort(t)
	apiCfgPath := s.writeAPIConfig(t, apiAddr1)
	workerCfgPath := s.writeWorkerConfig(t, s.sim.Config())

	api1 := probe.StartProcess(t, probe.ProcessConfig{}, s.apiBin, "-f", apiCfgPath)
	waitReadyProc(t, "http://"+apiAddr1, api1)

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
	s.sim.QueueCharge(accepted1.PaymentID, paymenttest.ChargeAction{
		HoldCommittedAttempt: committed,
	})

	worker1 := probe.StartProcess(t, probe.ProcessConfig{}, s.workerBin, "-f", workerCfgPath)

	var wireAttempt string
	select {
	case wireAttempt = <-committed:
	case <-worker1.Done():
		t.Fatalf("worker1 exited before committing charge: %v\n%s", worker1.Wait(), worker1.Output())
	case <-time.After(15 * time.Second):
		t.Fatalf("provider did not commit charge; worker1 logs:\n%s", worker1.Output())
	}

	var activeAttempt string
	check(t, s.payAdmin.QueryRow(ctx, `SELECT active_attempt_id::text FROM app.payments
		WHERE payment_id=$1 AND status='dispatching'`, accepted1.PaymentID).Scan(&activeAttempt))
	if wireAttempt == "" || wireAttempt != activeAttempt {
		t.Fatalf("X-Attempt-Id %q differs from active_attempt_id %q", wireAttempt, activeAttempt)
	}
	check(t, worker1.Kill())
	_ = worker1.Wait()
	check(t, api1.Kill())
	_ = api1.Wait()

	var (
		crashedStatus     string
		crashedChargeID   *string
		crashedScope      *string
		crashedAttemptID  *string
		crashedDispatches int64
		crashedInquiries  int64
	)
	check(t, s.payAdmin.QueryRow(ctx, `SELECT status, provider_charge_id, dedupe_scope, active_attempt_id::text, dispatch_count, inquiry_count
		FROM app.payments WHERE payment_id=$1`, accepted1.PaymentID).
		Scan(&crashedStatus, &crashedChargeID, &crashedScope, &crashedAttemptID, &crashedDispatches, &crashedInquiries))
	wantScope := s.workerClient.Capabilities().DedupeScope
	if crashedStatus != "dispatching" || crashedChargeID != nil ||
		crashedScope == nil || *crashedScope != wantScope || crashedDispatches != 1 || crashedInquiries != 0 {
		t.Fatalf("expected unresolved state after crash: status=%q charge_id=%v scope=%v dispatch=%d inquiry=%d",
			crashedStatus, crashedChargeID, crashedScope, crashedDispatches, crashedInquiries)
	}
	if crashedAttemptID == nil || *crashedAttemptID != wireAttempt {
		t.Fatal("crash lost the active provider attempt")
	}
	var provAuditKey string
	check(t, s.provAdmin.QueryRow(ctx, `SELECT idempotency_key FROM app.provider_audit_log
		WHERE kind='charge_command' AND merchant_ref=$1`, accepted1.PaymentID).Scan(&provAuditKey))
	if provAuditKey != accepted1.PaymentID {
		t.Fatalf("provider audit idempotency_key=%q, want payment_id=%q", provAuditKey, accepted1.PaymentID)
	}
	s.assertFacts(t, resID, 0, 0)
	s.assertCounts(t, resID, 1, 0, 1)

	_, err := s.payAdmin.Exec(ctx, `UPDATE app.river_leader SET expires_at = now() - interval '1 second'`)
	check(t, err)
	s.execOne(t, `UPDATE app.river_job
		SET attempted_at = now() - interval '2 minutes', scheduled_at = now() - interval '2 minutes'
		WHERE args @> jsonb_build_object('payment_id', $1::text) AND state IN ('running', 'retryable')`, accepted1.PaymentID)

	apiAddr2 := freePort(t)
	apiCfgPath2 := s.writeAPIConfig(t, apiAddr2)
	api2 := probe.StartProcess(t, probe.ProcessConfig{}, s.apiBin, "-f", apiCfgPath2)
	waitReadyProc(t, "http://"+apiAddr2, api2)
	worker2 := probe.StartProcess(t, probe.ProcessConfig{}, s.workerBin, "-f", workerCfgPath)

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

	waitCtx, cancelWait := context.WithTimeout(ctx, 20*time.Second)
	defer cancelWait()
	pending := errors.New("payment not reconciled")
	var lastView svc.PaymentView
	finalView, err := backoff.Retry(waitCtx, func() (svc.PaymentView, error) {
		select {
		case <-worker2.Done():
			return svc.PaymentView{}, backoff.Permanent(fmt.Errorf("worker2 exited early: %w", worker2.Wait()))
		case <-api2.Done():
			return svc.PaymentView{}, backoff.Permanent(fmt.Errorf("api2 exited early: %w", api2.Wait()))
		default:
		}
		code, view := getPayment(t, "http://"+apiAddr2, accepted1.PaymentID)
		lastView = view
		if code == http.StatusOK && view.Status == "succeeded" {
			return view, nil
		}
		return svc.PaymentView{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(50*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil || finalView.Status != "succeeded" || finalView.OrderID != orderID {
		t.Fatalf("payment did not reconcile to succeeded after restart: err=%v view=%+v\nworker2 logs:\n%s", err, lastView, worker2.Output())
	}

	charges, err := s.sim.ChargesForReference(ctx, accepted1.PaymentID)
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
	check(t, s.payAdmin.QueryRow(ctx, `SELECT p.provider_charge_id, p.dedupe_scope, p.outcome_event_id::text, p.evidence_source,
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
	s.assertCounts(t, resID, 1, 1, 1)
	s.assertFacts(t, resID, 1, 0)
	var factEventID, factOrderID, factChargeID, factEvidence string
	check(t, s.payAdmin.QueryRow(ctx, `SELECT event_id::text, COALESCE(order_id::text, ''), COALESCE(provider_charge_id, ''), evidence_source
		FROM app.payment_facts WHERE tenant_id=$1 AND reservation_id=$2`, s.actor.TenantID, resID).
		Scan(&factEventID, &factOrderID, &factChargeID, &factEvidence))
	if factEventID != outcomeEventID || factOrderID != orderID || factChargeID != charges[0].ID || factEvidence != payworker.EvidenceProviderInquiry {
		t.Fatalf("payment_facts mismatch: event=%q order=%q charge=%q evidence=%q", factEventID, factOrderID, factChargeID, factEvidence)
	}

	dupStatus, dupBody, _ := postPayment(t, "http://"+apiAddr2, uuid.New().String(), map[string]any{
		"reservation_id": resID,
		"order_id":       orderID,
		"amount_minor":   4200,
		"currency":       "USD",
		"payment_token":  "tok_synth_ok",
	})
	if dupStatus != http.StatusConflict {
		t.Fatalf("second key for settled reservation after restart status=%d body=%s, want 409", dupStatus, dupBody)
	}

	combinedLogs := api1.Output() + api2.Output() + worker1.Output() + worker2.Output()
	for _, secret := range []string{s.sim.CurrentAPIKey(), s.sim.OperatorAPIKey, "tok_synth_ok", idemKey} {
		if strings.Contains(combinedLogs, secret) {
			t.Fatalf("sensitive marker %q leaked into process logs", secret)
		}
	}
}

func (s *paymentSuite) testNormalSuccessAndDefinitiveDeclineControls(t *testing.T) {
	ctx := t.Context()
	orderOK := uuid.New().String()
	resOK := uuid.New().String()
	accOK := s.startPayment(t, resOK, orderOK, 1900, "tok_synth_ok")
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='succeeded' AND uncertain_since IS NULL AND dispatch_count=1 AND inquiry_count=0 AND payment_token IS NULL FROM app.payments WHERE payment_id=$1`, accOK.PaymentID)
	s.assertCounts(t, resOK, 1, 0, 1)
	s.assertFacts(t, resOK, 1, 0)

	orderRetry := uuid.New().String()
	resDec := uuid.New().String()
	idemKeyDec := uuid.New().String()
	accDec, _, err := s.paySvc.StartPayment(ctx, s.actor, idemKeyDec, svc.StartRequest{
		ReservationID: resDec, OrderID: orderRetry, AmountMinor: 2100, Currency: "USD", PaymentToken: "tok_synth_decline",
	})
	check(t, err)
	s.sim.QueueCharge(accDec.PaymentID, paymenttest.ChargeAction{
		DeclineCode:     "insufficient_funds",
		DropAfterCommit: true,
	})
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='declined' AND decline_code='insufficient_funds' AND evidence_source='provider_inquiry' AND uncertain_since IS NOT NULL FROM app.payments WHERE payment_id=$1`, accDec.PaymentID)
	s.assertCounts(t, resDec, 1, 1, 0)
	s.assertFacts(t, resDec, 0, 1)

	replayedDec, outcomeDec, err := s.paySvc.StartPayment(ctx, s.actor, idemKeyDec, svc.StartRequest{
		ReservationID: resDec, OrderID: orderRetry, AmountMinor: 2100, Currency: "USD", PaymentToken: "tok_synth_decline",
	})
	check(t, err)
	if outcomeDec != idempotency.OutcomeReplayed || replayedDec.PaymentID != accDec.PaymentID || replayedDec.Status != "pending" {
		t.Fatalf("replay of original declined key got %+v outcome=%q", replayedDec, outcomeDec)
	}
	viewDec, err := s.paySvc.GetPayment(ctx, s.actor, accDec.PaymentID)
	check(t, err)
	if viewDec.Status != "declined" || viewDec.DeclineCode != "insufficient_funds" || viewDec.OrderID != orderRetry {
		t.Fatalf("GET declined payment returned %+v", viewDec)
	}

	rejectedKey := uuid.New().String()
	if _, _, err := s.paySvc.StartPayment(ctx, s.actor, rejectedKey, svc.StartRequest{
		ReservationID: resDec, OrderID: orderRetry, AmountMinor: 2100, Currency: "USD", PaymentToken: "tok_synth_ok",
	}); !errors.Is(err, svc.ErrConflict) {
		t.Fatalf("new payment on declined reservation got %v, want svc.ErrConflict", err)
	}
	var decPayments, decReceipts, decJobs int
	check(t, s.payAdmin.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM app.payments WHERE tenant_id=$1 AND reservation_id=$2),
		(SELECT count(*) FROM app.request_receipt WHERE idempotency_key=$3),
		(SELECT count(*) FROM app.river_job WHERE args @> jsonb_build_object('payment_id', $4::text))`,
		s.actor.TenantID, resDec, rejectedKey, accDec.PaymentID).Scan(&decPayments, &decReceipts, &decJobs))
	if decPayments != 1 || decReceipts != 0 || decJobs != 1 {
		t.Fatalf("rejected payment on declined reservation mutated state: payments=%d receipts=%d jobs=%d", decPayments, decReceipts, decJobs)
	}
	s.assertCounts(t, resDec, 1, 1, 0)
	s.assertFacts(t, resDec, 0, 1)

	resNew := uuid.New().String()
	accNewRes := s.startPayment(t, resNew, orderRetry, 2100, "tok_synth_ok")
	if accNewRes.PaymentID == accDec.PaymentID {
		t.Fatal("fresh payment on new reservation reused declined payment_id")
	}
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='succeeded' FROM app.payments WHERE payment_id=$1`, accNewRes.PaymentID)
	s.assertCounts(t, resNew, 1, 0, 1)
	s.assertFacts(t, resNew, 1, 0)

	var decFactRes, decFactOrder, decFactPay, okFactRes, okFactOrder, okFactPay string
	check(t, s.payAdmin.QueryRow(ctx, `SELECT reservation_id::text, COALESCE(order_id::text, ''), payment_id::text
		FROM app.payment_facts WHERE tenant_id=$1 AND reservation_id=$2 AND outcome='declined'`,
		s.actor.TenantID, resDec).Scan(&decFactRes, &decFactOrder, &decFactPay))
	check(t, s.payAdmin.QueryRow(ctx, `SELECT reservation_id::text, COALESCE(order_id::text, ''), payment_id::text
		FROM app.payment_facts WHERE tenant_id=$1 AND reservation_id=$2 AND outcome='succeeded'`,
		s.actor.TenantID, resNew).Scan(&okFactRes, &okFactOrder, &okFactPay))
	if decFactRes != resDec || okFactRes != resNew || decFactOrder != orderRetry || okFactOrder != orderRetry || decFactPay == okFactPay {
		t.Fatalf("fact correlation mismatch: declined=(%s,%s,%s) succeeded=(%s,%s,%s)",
			decFactRes, decFactOrder, decFactPay, okFactRes, okFactOrder, okFactPay)
	}

	resRaceKeys := uuid.New().String()
	keyA := uuid.New().String()
	keyB := uuid.New().String()
	startBarrier := make(chan struct{})
	openBarrier := sync.OnceFunc(func() { close(startBarrier) })
	type raceRes struct {
		acc svc.AcceptedPayment
		out idempotency.Outcome
		err error
	}
	results := make(chan raceRes, 2)
	var wg sync.WaitGroup
	for _, idem := range []string{keyA, keyB} {
		wg.Go(func() {
			<-startBarrier
			acc, out, runErr := s.paySvc.StartPayment(ctx, s.actor, idem, svc.StartRequest{
				ReservationID: resRaceKeys, OrderID: orderRetry, AmountMinor: 2200, Currency: "USD", PaymentToken: "tok_synth_ok",
			})
			results <- raceRes{acc: acc, out: out, err: runErr}
		})
	}
	t.Cleanup(func() {
		openBarrier()
		wg.Wait()
	})
	openBarrier()
	wg.Wait()
	close(results)
	var winners, conflicts int
	var winnerID string
	for r := range results {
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
	check(t, s.payAdmin.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM app.payments WHERE tenant_id=$1 AND reservation_id=$2),
		(SELECT count(*) FROM app.request_receipt WHERE idempotency_key IN ($3, $4)),
		(SELECT count(*) FROM app.river_job WHERE args @> jsonb_build_object('payment_id', $5::text))`,
		s.actor.TenantID, resRaceKeys, keyA, keyB, winnerID).Scan(&racePayments, &raceReceipts, &raceJobs))
	if racePayments != 1 || raceReceipts != 1 || raceJobs != 1 {
		t.Fatalf("concurrent race left extraneous state: payments=%d receipts=%d jobs=%d", racePayments, raceReceipts, raceJobs)
	}
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='succeeded' FROM app.payments WHERE payment_id=$1`, winnerID)
	s.assertCounts(t, resRaceKeys, 1, 0, 1)
	s.assertFacts(t, resRaceKeys, 1, 0)
}

func (s *paymentSuite) testAmbiguousDeclineAfterDebit(t *testing.T) {
	ctx := t.Context()
	resID := uuid.New().String()
	acc := s.startPayment(t, resID, uuid.New().String(), 4200, "tok_synth_ok")
	s.sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{
		ChargeID: "chg-1",
		RawReply: `{"id":"chg-1","merchant_ref":"` + acc.PaymentID + `","amount_minor":4200,"currency":"USD",
			"status":"succeeded","status":"declined","decline_code":"declined"}`,
	})
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='uncertain' AND last_error_code='payment_invalid_reply' AND provider_charge_id IS NULL
			FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
	s.assertCounts(t, resID, 1, 0, 1)
	s.assertFacts(t, resID, 0, 0)
	s.resumePayment(t, acc.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='succeeded' AND evidence_source='provider_inquiry' FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
	s.assertCounts(t, resID, 1, 1, 1)
	s.assertFacts(t, resID, 1, 0)
}

func (s *paymentSuite) testInvalidEvidenceUntilVerifiedInquiry(t *testing.T) {
	ctx := t.Context()
	resID := uuid.New().String()
	acc := s.startPayment(t, resID, uuid.New().String(), 4200, "tok_synth_async")
	const badID = `"id":"chg/1","status":"processing"`
	charge := func(fields string) string {
		return `{` + fields + `,"merchant_ref":"` + acc.PaymentID + `","amount_minor":4200,"currency":"USD"}`
	}
	s.sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{RawReply: charge(badID)})
	s.sim.QueueInquiry(acc.PaymentID,
		paymenttest.InquiryAction{RawReply: `{"charges":[` + charge(badID) + `]}`},
		paymenttest.InquiryAction{RawReply: `{"charges":[` + charge(`"id":"chg-1","status":"succeeded","status":"declined","decline_code":"declined"`) + `]}`},
	)
	for inquiries := range 3 {
		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND dispatch_count=1 AND inquiry_count=$2 AND provider_charge_id IS NULL
				AND not_found_since IS NULL AND last_error_code='payment_invalid_reply'
				FROM app.payments WHERE payment_id=$1`, acc.PaymentID, inquiries)
		s.assertCounts(t, resID, 1, inquiries, 0)
		s.assertFacts(t, resID, 0, 0)
		s.resumePayment(t, acc.PaymentID)
	}
	charges, err := s.sim.ChargesForReference(ctx, acc.PaymentID)
	check(t, err)
	if len(charges) != 1 {
		t.Fatalf("got %d charges, want one", len(charges))
	}
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='processing' AND provider_charge_id=$2 AND inquiry_count=3 FROM app.payments WHERE payment_id=$1`,
		acc.PaymentID, charges[0].ID)
	s.assertFacts(t, resID, 0, 0)
	check(t, s.sim.SettleCharge(ctx, charges[0].ID, "succeeded", ""))
	s.resumePayment(t, acc.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='succeeded' AND provider_charge_id=$2 AND dispatch_count=1 AND inquiry_count=4 FROM app.payments WHERE payment_id=$1`,
		acc.PaymentID, charges[0].ID)
	s.assertCounts(t, resID, 1, 4, 1)
	s.assertFacts(t, resID, 1, 0)
}

func (s *paymentSuite) testTemporaryUnknownProcessingLaggedLookupAndOperatorRecovery(t *testing.T) {
	ctx := t.Context()
	resProc := uuid.New().String()
	accProc := s.startPayment(t, resProc, uuid.New().String(), 3300, "tok_synth_async")
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='processing' AND provider_charge_id IS NOT NULL FROM app.payments WHERE payment_id=$1`, accProc.PaymentID)
	s.assertFacts(t, resProc, 0, 0)
	s.assertCounts(t, resProc, 1, 0, 0)

	chargesProc, err := s.sim.ChargesForReference(ctx, accProc.PaymentID)
	check(t, err)
	check(t, s.sim.SettleCharge(ctx, chargesProc[0].ID, "succeeded", ""))
	s.resumePayment(t, accProc.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, accProc.PaymentID)
	s.assertCounts(t, resProc, 1, 1, 1)
	s.assertFacts(t, resProc, 1, 0)

	resLag := uuid.New().String()
	accLag := s.startPayment(t, resLag, uuid.New().String(), 4400, "tok_synth_ok")
	s.sim.QueueCharge(accLag.PaymentID, paymenttest.ChargeAction{
		VisibleDelay:    time.Hour,
		DropAfterCommit: true,
	})
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, accLag.PaymentID)
	s.resumePayment(t, accLag.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='uncertain' AND not_found_since IS NOT NULL AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, accLag.PaymentID)
	s.assertFacts(t, resLag, 0, 0)
	s.assertCounts(t, resLag, 1, 1, 1)

	chargesLag, err := s.sim.ChargesForReference(ctx, accLag.PaymentID)
	check(t, err)
	check(t, s.sim.MakeVisible(ctx, chargesLag[0].ID))
	s.resumePayment(t, accLag.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=2 FROM app.payments WHERE payment_id=$1`, accLag.PaymentID)
	s.assertCounts(t, resLag, 1, 2, 1)
	s.assertFacts(t, resLag, 1, 0)

	resEsc, orderEsc, payEsc, _ := s.startEscalatedPayment(t, s.workerClient, 2, paymenttest.ChargeAction{DropAfterCommit: true})
	s.assertFacts(t, resEsc, 0, 0)

	viewEsc, err := s.paySvc.GetPayment(ctx, s.actor, payEsc)
	check(t, err)
	if viewEsc.Status != "under_review" {
		t.Fatalf("expected under_review for needs_reconciliation, got %q", viewEsc.Status)
	}

	chargesEsc, err := s.sim.ChargesForReference(ctx, payEsc)
	check(t, err)
	opOut, err := s.opClient.PrepareCharge(provider.ChargeRequest{
		PaymentID: payEsc, ReservationID: resEsc, AmountMinor: 5500, Currency: "USD", PaymentToken: "tok_synth_ok",
	})
	check(t, err)
	if _, err := opOut.Send(ctx); err == nil {
		t.Fatal("read-only operator key unexpectedly succeeded on POST /v1/charges")
	}

	recoverHandler := s.recoverHandler(s.workerClient)
	_, err = payrecover.Run(ctx, s.workerPool, payrecover.Approval{
		ID: uuid.New().String(), PaymentID: payEsc, Action: payrecover.ActionConfirmSucceeded,
		Actor: "ops-pay", Reason: "wrong charge id must fail",
		ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ProviderName: "simpay", ProviderChargeID: chargesLag[0].ID, RequireProviderCheck: true,
	}, recoverHandler)
	if !errors.Is(err, payrecover.ErrIneligible) {
		t.Fatalf("wrong provider_charge_id got %v, want ErrIneligible", err)
	}

	approval := payrecover.Approval{
		ID: uuid.New().String(), PaymentID: payEsc, Action: payrecover.ActionConfirmSucceeded,
		Actor: "ops-pay", Reason: "verified against provider ledger",
		EvidenceRef:    "inc-p34-01",
		ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ProviderName: "simpay", ProviderChargeID: chargesEsc[0].ID, RequireProviderCheck: true,
	}
	gateTracer := &commitTracer{}
	gate, tp := s.openGatedPool(t, "payments_worker", true, gateTracer)
	gateTracer.onCommit = gate.Hold
	gateDone := make(chan error, 1)
	go func() {
		_, runErr := payrecover.Run(ctx, tp, approval, recoverHandler)
		gateDone <- runErr
	}()
	waitGate := sync.OnceValue(func() error { return <-gateDone })
	t.Cleanup(func() {
		gate.Drop()
		_ = waitGate()
	})
	gate.Wait(t)
	gate.Drop()
	if err := waitGate(); !errors.Is(err, payrecover.ErrOutcomeUnknown) {
		t.Fatalf("lost recovery commit got %v, want ErrOutcomeUnknown", err)
	}

	approvalPath := filepath.Join(t.TempDir(), "approval.json")
	approvalRaw, err := json.Marshal(approval)
	check(t, err)
	check(t, os.WriteFile(approvalPath, approvalRaw, 0o600))
	recCfgPath := filepath.Join(t.TempDir(), "recover.json")
	recCfgRaw, err := json.Marshal(map[string]any{
		"Postgres":                 s.workerCfg,
		"Operator":                 "ops-pay",
		"ApprovalFile":             approvalPath,
		"Provider":                 s.sim.Config(),
		"OperatorProvider":         s.sim.OperatorConfig(),
		"DispatchSettleWaitMillis": 10,
	})
	check(t, err)
	check(t, os.WriteFile(recCfgPath, recCfgRaw, 0o600))
	stdout, err := exec.CommandContext(ctx, s.recoverBin, "-f", recCfgPath).Output()
	check(t, err)
	for _, secret := range []string{s.sim.CurrentAPIKey(), s.sim.OperatorAPIKey, "tok_synth_ok"} {
		if strings.Contains(string(stdout), secret) {
			t.Fatalf("payment-recover output leaked %q: %s", secret, stdout)
		}
	}
	var rep payrecover.Report
	check(t, json.Unmarshal(stdout, &rep))
	if !rep.AlreadyApplied || rep.Status != "succeeded" || rep.ProviderChargeID != chargesEsc[0].ID || rep.UncertainSince == nil || rep.OrderID != orderEsc {
		t.Fatalf("unexpected idempotent recovery replay report: %+v", rep)
	}
	s.assertFacts(t, resEsc, 1, 0)
	var escFactOrder string
	check(t, s.payAdmin.QueryRow(ctx, `SELECT COALESCE(order_id::text, '') FROM app.payment_facts WHERE payment_id=$1`, payEsc).Scan(&escFactOrder))
	if escFactOrder != orderEsc {
		t.Fatalf("confirm_succeeded payment_facts order_id=%q, want %q", escFactOrder, orderEsc)
	}
}

func (s *paymentSuite) testGuardedIdempotentReplayPayloadDriftAndOperatorActions(t *testing.T) {
	ctx := t.Context()
	caps := s.workerClient.Capabilities()

	resPreSendCrash := uuid.New().String()
	accReplay := s.startPayment(t, resPreSendCrash, uuid.New().String(), 2750, "tok_synth_ok")
	preparedOut, err := s.workerClient.PrepareCharge(provider.ChargeRequest{
		PaymentID: accReplay.PaymentID, ReservationID: resPreSendCrash, AmountMinor: 2750, Currency: "USD", PaymentToken: "tok_synth_ok",
	})
	check(t, err)
	s.execOne(t, `UPDATE app.payments
		SET status='dispatching', dedupe_scope=$2, request_sha256=$3, active_attempt_id=$4, dispatch_count=1,
			first_dispatched_at=now() - interval '1 minute', last_dispatched_at=now() - interval '1 minute'
		WHERE payment_id=$1`, accReplay.PaymentID, caps.DedupeScope, preparedOut.RequestSHA256[:], uuid.New().String())
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='uncertain' AND not_found_since IS NOT NULL AND inquiry_count=1 AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, accReplay.PaymentID)
	s.assertCounts(t, resPreSendCrash, 0, 0, 0)
	inqsPreSend, err := s.sim.InquiriesForReference(ctx, accReplay.PaymentID)
	check(t, err)
	if inqsPreSend != 1 {
		t.Fatalf("expected 1 provider status inquiry before guarded POST, got %d", inqsPreSend)
	}

	s.execOne(t, `UPDATE app.payments SET not_found_since = now() - interval '1 minute', last_inquired_at = now() - interval '1 minute' WHERE payment_id=$1`, accReplay.PaymentID)
	s.resumePayment(t, accReplay.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='uncertain' AND inquiry_count=2 AND dispatch_count=1 AND last_error_code='payment_not_found' FROM app.payments WHERE payment_id=$1`, accReplay.PaymentID)
	s.assertCounts(t, resPreSendCrash, 0, 0, 0)

	s.sim.QueueCharge(accReplay.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
	s.resumePayment(t, accReplay.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='uncertain' AND dispatch_count=2 AND not_found_since IS NULL FROM app.payments WHERE payment_id=$1`, accReplay.PaymentID)
	s.assertCounts(t, resPreSendCrash, 1, 2, 1)

	s.resumePayment(t, accReplay.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='succeeded' AND dispatch_count=2 AND inquiry_count=3 AND evidence_source='provider_inquiry' FROM app.payments WHERE payment_id=$1`, accReplay.PaymentID)
	s.assertCounts(t, resPreSendCrash, 1, 3, 1)
	s.assertFacts(t, resPreSendCrash, 1, 0)

	resDrift := uuid.New().String()
	accDrift := s.startPayment(t, resDrift, uuid.New().String(), 2850, "tok_synth_ok")
	badHash := bytes.Repeat([]byte{0x7f}, 32)
	s.execOne(t, `UPDATE app.payments
		SET status='uncertain', dedupe_scope=$2, request_sha256=$3, dispatch_count=1, inquiry_count=2,
			first_dispatched_at=now() - interval '1 minute', last_dispatched_at=now() - interval '1 minute',
			last_inquired_at=now() - interval '30 seconds', uncertain_since=now() - interval '1 minute',
			not_found_since=now() - interval '1 minute', last_error_code='payment_not_found'
		WHERE payment_id=$1`, accDrift.PaymentID, caps.DedupeScope, badHash)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='needs_reconciliation' AND last_error_code='payment_conflict' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, accDrift.PaymentID)
	s.assertCounts(t, resDrift, 0, 0, 0)
	s.assertFacts(t, resDrift, 0, 0)

	resDecRec, orderDecRec, payDecRec, _ := s.startEscalatedPayment(t, s.workerClient, 2, paymenttest.ChargeAction{DeclineCode: "card_expired", DropAfterCommit: true})
	recHandler := s.recoverHandler(s.workerClient)
	declinedCharges, err := s.sim.ChargesForReference(ctx, payDecRec)
	check(t, err)
	decRep, err := payrecover.Run(ctx, s.workerPool, payrecover.Approval{
		ID: uuid.New().String(), PaymentID: payDecRec, Action: payrecover.ActionConfirmDeclined,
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
	s.assertFacts(t, resDecRec, 0, 1)
	var decRecFactOrder string
	check(t, s.payAdmin.QueryRow(ctx, `SELECT COALESCE(order_id::text, '') FROM app.payment_facts WHERE payment_id=$1`, payDecRec).Scan(&decRecFactOrder))
	if decRecFactOrder != orderDecRec {
		t.Fatalf("confirm_declined payment_facts order_id=%q, want %q", decRecFactOrder, orderDecRec)
	}
	s.assertCounts(t, resDecRec, 1, 2, 0)
	if _, _, err := s.paySvc.StartPayment(ctx, s.actor, uuid.New().String(), svc.StartRequest{
		ReservationID: resDecRec, OrderID: orderDecRec, AmountMinor: 3500, Currency: "USD", PaymentToken: "tok_synth_ok",
	}); !errors.Is(err, svc.ErrConflict) {
		t.Fatalf("new payment on operator-declined reservation got %v, want svc.ErrConflict", err)
	}
}

func (s *paymentSuite) testConcurrentUserRetryAndZombieWorkerFencing(t *testing.T) {
	ctx := t.Context()
	resRace, orderRace := uuid.New().String(), uuid.New().String()
	idemKey := uuid.New().String()
	acc, _, err := s.paySvc.StartPayment(ctx, s.actor, idemKey, svc.StartRequest{
		ReservationID: resRace, OrderID: orderRace, AmountMinor: 6100, Currency: "USD", PaymentToken: "tok_synth_ok",
	})
	check(t, err)

	started := make(chan struct{})
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	s.sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{Started: started, Block: release})

	r1 := jobs.NewRegistry()
	r1.SetStopBudget(payworker.DefaultSoftStop, payworker.DefaultDrain)
	jobs.Register(r1, payenqueue.Queue, 1, &payworker.Worker{
		Pool: s.workerPool, Provider: s.workerClient, OnSettledTx: payworker.RecordFactTx, CallTimeout: 5 * time.Second,
	})
	w1Done, w1Err, stopW1 := startBackground(t, ctx, func(runCtx context.Context) error {
		return jobs.Run(runCtx, s.workerPool, r1)
	})
	t.Cleanup(releaseOnce)

	select {
	case <-started:
	case <-w1Done:
		t.Fatalf("w1 exited before reaching provider: %v", w1Err())
	case <-time.After(15 * time.Second):
		t.Fatal("w1 did not reach provider charge")
	}

	sameReplay, outcome, err := s.paySvc.StartPayment(ctx, s.actor, idemKey, svc.StartRequest{
		ReservationID: resRace, OrderID: orderRace, AmountMinor: 6100, Currency: "USD", PaymentToken: "tok_synth_ok",
	})
	check(t, err)
	if sameReplay.PaymentID != acc.PaymentID || outcome != "replayed" {
		t.Fatalf("concurrent same-key replay got %+v outcome=%q", sameReplay, outcome)
	}
	if _, _, err := s.paySvc.StartPayment(ctx, s.actor, uuid.New().String(), svc.StartRequest{
		ReservationID: resRace, OrderID: orderRace, AmountMinor: 6100, Currency: "USD", PaymentToken: "tok_synth_ok",
	}); !errors.Is(err, svc.ErrConflict) {
		t.Fatalf("concurrent new-key for same reservation got %v, want ErrConflict", err)
	}
	if _, _, err := s.paySvc.StartPayment(ctx, s.actor, idemKey, svc.StartRequest{
		ReservationID: resRace, OrderID: orderRace, AmountMinor: 9999, Currency: "USD", PaymentToken: "tok_synth_ok",
	}); !errors.Is(err, idempotency.ErrMismatch) {
		t.Fatalf("same key with mutated amount got %v, want idempotency.ErrMismatch", err)
	}
	if _, _, err := s.paySvc.StartPayment(ctx, s.actor, idemKey, svc.StartRequest{
		ReservationID: resRace, OrderID: uuid.New().String(), AmountMinor: 6100, Currency: "USD", PaymentToken: "tok_synth_ok",
	}); !errors.Is(err, idempotency.ErrMismatch) {
		t.Fatalf("same key with mutated order_id got %v, want idempotency.ErrMismatch", err)
	}

	if _, err := payrecover.Run(ctx, s.workerPool, payrecover.Approval{
		ID: uuid.New().String(), PaymentID: acc.PaymentID, Action: payrecover.ActionConfirmDeclined,
		Actor: "ops-pay", Reason: "must fail while running",
		EvidenceRef: "inc-running", ExpectedStatus: "dispatching", ExpectedDispatchCount: 1,
		ExpectedJobState: "available", ExpectedJobAttempt: 1, DeclineCode: "cancelled",
	}, payrecover.Handler{Provider: s.workerClient, DispatchSettleWait: 10 * time.Millisecond}); !errors.Is(err, payrecover.ErrRunning) {
		t.Fatalf("recovery during running job got %v, want ErrRunning", err)
	}

	newAttempt := uuid.New().String()
	s.execOne(t, `UPDATE app.payments SET active_attempt_id=$2 WHERE payment_id=$1`, acc.PaymentID, newAttempt)
	releaseOnce()

	awaitSQLOrDone(t, ctx, s.payAdmin, w1Done, w1Err, 10*time.Second, 20*time.Millisecond,
		`SELECT state::text IN ('retryable', 'available') FROM app.river_job WHERE args @> jsonb_build_object('payment_id', $1::text)`,
		acc.PaymentID)
	check(t, stopW1())

	var stillDispatching bool
	check(t, s.payAdmin.QueryRow(ctx, `SELECT status='dispatching' AND active_attempt_id=$2 AND provider_charge_id IS NULL FROM app.payments WHERE payment_id=$1`, acc.PaymentID, newAttempt).Scan(&stillDispatching))
	if !stillDispatching {
		t.Fatal("fenced zombie worker overwrote active_attempt_id")
	}
	s.assertFacts(t, resRace, 0, 0)

	s.resumePayment(t, acc.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
	s.assertCounts(t, resRace, 1, 1, 1)
	s.assertFacts(t, resRace, 1, 0)
}

func (s *paymentSuite) testPreSendPrecisionLostInquiryBoundariesAndTelemetryRedaction(t *testing.T) {
	t.Run("confirmedPreSendDialAndTLSKeepRetryableEvenWithoutLookup", func(t *testing.T) {
		ctx := t.Context()
		closedSrv := httptest.NewTestServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		closedSrv.StartTLS()
		closedURL := closedSrv.URL
		closedSrv.Close()

		closedCfg := s.sim.Config()
		closedCfg.BaseURL = closedURL
		closedCfg.DisableLookupByRef = true
		closedCfg.DisableIdempotency = true
		closedClient := s.newProviderClient(t, closedCfg)

		untrustedCfg := s.sim.Config()
		untrustedCfg.CAFile = ""
		untrustedCfg.DisableLookupByRef = true
		untrustedCfg.DisableIdempotency = true
		untrustedClient := s.newProviderClient(t, untrustedCfg)

		validNoLookupCfg := s.sim.Config()
		validNoLookupCfg.DisableLookupByRef = true
		validNoLookupCfg.DisableIdempotency = true
		validNoLookupClient := s.newProviderClient(t, validNoLookupCfg)

		for _, tc := range []struct {
			name   string
			client *httpprovider.Client
		}{
			{name: "dial_refused", client: closedClient},
			{name: "untrusted_tls", client: untrustedClient},
		} {
			t.Run(tc.name, func(t *testing.T) {
				subCtx := t.Context()
				resID := uuid.New().String()
				acc := s.startPayment(t, resID, uuid.New().String(), 2600, "tok_synth_ok")
				runWorkerUntil(t, subCtx, s.payAdmin, s.workerPool, tc.client, 50*time.Millisecond,
					`SELECT p.status='retryable' AND p.uncertain_since IS NULL AND p.last_error_code='payment_provider_unavailable'
						AND j.state IN ('retryable', 'available') AND j.attempt >= 1
						FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
						WHERE p.payment_id=$1`, acc.PaymentID)
				s.assertCounts(t, resID, 0, 0, 0)
				s.assertFacts(t, resID, 0, 0)

				s.resumePayment(t, acc.PaymentID)
				runWorkerUntil(t, subCtx, s.payAdmin, s.workerPool, validNoLookupClient, 50*time.Millisecond,
					`SELECT status='succeeded' AND evidence_source='provider_direct' AND uncertain_since IS NULL AND payment_token IS NULL
						FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
				s.assertCounts(t, resID, 1, 0, 1)
				s.assertFacts(t, resID, 1, 0)
			})
		}

		resAlreadyUncertain := uuid.New().String()
		accUnc := s.startPayment(t, resAlreadyUncertain, uuid.New().String(), 2650, "tok_synth_ok")
		prepared, err := s.workerClient.PrepareCharge(provider.ChargeRequest{
			PaymentID: accUnc.PaymentID, ReservationID: resAlreadyUncertain, AmountMinor: 2650, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		closedSameScopeCfg := s.sim.Config()
		closedSameScopeCfg.BaseURL = closedURL
		closedSameScopeClient := s.newProviderClient(t, closedSameScopeCfg)
		s.execOne(t, `UPDATE app.payments
			SET status='uncertain', dedupe_scope=$2, request_sha256=$3, dispatch_count=1, inquiry_count=2,
				first_dispatched_at=now() - interval '2 minutes', last_dispatched_at=now() - interval '2 minutes',
				uncertain_since=now() - interval '2 minutes', not_found_since=now() - interval '2 minutes',
				last_inquired_at=now() - interval '30 seconds', last_error_code='payment_not_found'
			WHERE payment_id=$1`, accUnc.PaymentID, closedSameScopeClient.Capabilities().DedupeScope, prepared.RequestSHA256[:])
		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, closedSameScopeClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND uncertain_since IS NOT NULL AND dispatch_count=2 AND last_error_code='payment_provider_unavailable'
				FROM app.payments WHERE payment_id=$1`, accUnc.PaymentID)
		s.assertFacts(t, resAlreadyUncertain, 0, 0)
		s.execOne(t, `UPDATE app.river_job SET state='cancelled', finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accUnc.PaymentID)
	})

	t.Run("lostInquiryReplyDoesNotProveAbsenceAndLaterReconciles", func(t *testing.T) {
		ctx := t.Context()
		shortCfg := s.sim.Config()
		shortCfg.RequestTimeoutMillis = 250
		shortClient := s.newProviderClient(t, shortCfg)

		resID := uuid.New().String()
		acc := s.startPayment(t, resID, uuid.New().String(), 3100, "tok_synth_ok")
		s.sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
		inqReached := make(chan struct{})
		s.sim.QueueInquiry(acc.PaymentID, paymenttest.InquiryAction{HoldUntilDisconnect: inqReached})

		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, shortClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND dispatch_count=1 AND inquiry_count=0 FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		s.assertCounts(t, resID, 1, 0, 1)
		s.assertFacts(t, resID, 0, 0)

		s.resumePayment(t, acc.PaymentID)
		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, shortClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND dispatch_count=1 AND inquiry_count=1 AND not_found_since IS NULL AND last_error_code='payment_provider_unavailable'
				FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		select {
		case <-inqReached:
		default:
			t.Fatal("inquiry never reached provider before timeout")
		}
		s.assertCounts(t, resID, 1, 1, 1)
		s.assertFacts(t, resID, 0, 0)

		s.resumePayment(t, acc.PaymentID)
		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=2 AND evidence_source='provider_inquiry'
				FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		s.assertCounts(t, resID, 1, 2, 1)
		s.assertFacts(t, resID, 1, 0)
	})

	t.Run("expiredPayByAndZeroIdempotencyWindowBlockUnsafeAutoReplay", func(t *testing.T) {
		zeroWindowCfg := s.sim.Config()
		zeroWindowCfg.DisableIdempotency = true
		zeroWindowCfg.DisableLookupByRef = false
		zeroWindowClient := s.newProviderClient(t, zeroWindowCfg)

		for _, tc := range []struct {
			name        string
			client      *httpprovider.Client
			expirePayBy bool
		}{
			{name: "expired_pay_by_post_lag_not_found", client: s.workerClient, expirePayBy: true},
			{name: "zero_idempotency_window_post_lag_not_found", client: zeroWindowClient, expirePayBy: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				resID := uuid.New().String()
				acc := s.startPayment(t, resID, uuid.New().String(), 3400, "tok_synth_ok")
				prepared, err := tc.client.PrepareCharge(provider.ChargeRequest{
					PaymentID: acc.PaymentID, ReservationID: resID, AmountMinor: 3400, Currency: "USD", PaymentToken: "tok_synth_ok",
				})
				check(t, err)
				payByExpr := "pay_by"
				if tc.expirePayBy {
					payByExpr = "now() - interval '1 minute'"
				}
				s.execOne(t, `UPDATE app.payments
					SET status='uncertain', dedupe_scope=$2, request_sha256=$3, dispatch_count=1, inquiry_count=2,
						first_dispatched_at=now() - interval '2 minutes', last_dispatched_at=now() - interval '2 minutes',
						uncertain_since=now() - interval '2 minutes', not_found_since=now() - interval '2 minutes',
						last_inquired_at=now() - interval '30 seconds', last_error_code='payment_not_found',
						pay_by=`+payByExpr+`
					WHERE payment_id=$1`, acc.PaymentID, tc.client.Capabilities().DedupeScope, prepared.RequestSHA256[:])

				runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, tc.client, 50*time.Millisecond,
					`SELECT p.status='needs_reconciliation' AND p.dispatch_count=1 AND p.last_error_code='payment_reconciliation_required'
						AND j.state='cancelled'
						FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
						WHERE p.payment_id=$1`, acc.PaymentID)
				s.assertCounts(t, resID, 0, 0, 0)
				s.assertFacts(t, resID, 0, 0)

				rep, err := payrecover.Inspect(ctx, s.workerPool, acc.PaymentID, payrecover.Handler{Provider: tc.client})
				check(t, err)
				if rep.Status != "needs_reconciliation" || !rep.HadUncertain || rep.Closed || rep.WithinPayWindow == tc.expirePayBy {
					t.Fatalf("unexpected inspect report for %s: %+v", tc.name, rep)
				}
			})
		}
	})

	t.Run("currencyMismatchOnInquiryEscalatesWithoutEmittingFact", func(t *testing.T) {
		ctx := t.Context()
		resID := uuid.New().String()
		acc := s.startPayment(t, resID, uuid.New().String(), 3900, "tok_synth_ok")

		url, caPath, keyPath := startTLSProviderStub(t, "currency-mismatch-secret", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				panic(http.ErrAbortHandler)
			}
			_, _ = w.Write([]byte(`{"charges":[{"id":"chg-eur-1","merchant_ref":"` + acc.PaymentID + `","amount_minor":3900,"currency":"EUR","status":"succeeded"}]}`))
		}))
		mismatchClient := s.newProviderClient(t, httpprovider.Config{
			BaseURL: url, AccountID: "merchant-01", APIKeyFile: keyPath, CAFile: caPath,
		})

		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, mismatchClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		s.resumePayment(t, acc.PaymentID)
		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, mismatchClient, 50*time.Millisecond,
			`SELECT p.status='needs_reconciliation' AND p.last_error_code='payment_conflict' AND j.state='cancelled'
				FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
				WHERE p.payment_id=$1`, acc.PaymentID)
		s.assertFacts(t, resID, 0, 0)
	})

	t.Run("telemetryLogsErrorsAndReportsRedactCanaries", func(t *testing.T) {
		ctx := t.Context()
		const (
			tokenCanary = "tok_synth_otel"
			keyCanary   = "test-otel-marker"
			bodyCanary  = "raw-body-otel-marker"
		)
		logs := safelogtest.Capture(t)
		rec := oteltest.RecordSpans(t)

		resID := uuid.New().String()
		acc := s.startPayment(t, resID, uuid.New().String(), 4700, tokenCanary)

		var postAttempts atomic.Int32
		url, caPath, keyPath := startTLSProviderStub(t, keyCanary, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				postAttempts.Add(1)
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"error":"` + bodyCanary + `","token":"` + tokenCanary + `"}`))
				return
			}
			_, _ = w.Write([]byte(`{"charges":[{"id":"chg-canary-ok","merchant_ref":"` + acc.PaymentID + `","amount_minor":4700,"currency":"USD","status":"succeeded"}]}`))
		}))
		canaryClient := s.newProviderClient(t, httpprovider.Config{
			BaseURL: url, AccountID: "merchant-01", APIKeyFile: keyPath, CAFile: caPath,
		})

		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, canaryClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		uncertainRep, err := payrecover.Inspect(ctx, s.workerPool, acc.PaymentID, payrecover.Handler{Provider: canaryClient})
		check(t, err)
		if uncertainRep.Status != "uncertain" || uncertainRep.LastErrorCode != "payment_unconfirmed" {
			t.Fatalf("unexpected uncertain inspect report: %+v", uncertainRep)
		}
		uncertainRepJSON, err := json.Marshal(uncertainRep)
		check(t, err)
		s.resumePayment(t, acc.PaymentID)
		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, canaryClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=1 AND payment_token IS NULL FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		if postAttempts.Load() != 1 {
			t.Fatalf("expected 1 POST attempt, got %d", postAttempts.Load())
		}
		s.assertFacts(t, resID, 1, 0)

		rep, err := payrecover.Inspect(ctx, s.workerPool, acc.PaymentID, payrecover.Handler{Provider: canaryClient})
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
		check(t, s.payAdmin.QueryRow(ctx, `SELECT EXISTS (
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
}

func (s *paymentSuite) testPermanentRejectionAfterUncertainEscalatesWithoutDeclining(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		errCode string
	}{
		{name: "http_400_after_uncertain", status: http.StatusBadRequest, errCode: "invalid_request"},
		{name: "http_422_after_uncertain", status: http.StatusUnprocessableEntity, errCode: "validation_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			resID := uuid.New().String()
			acc := s.startPayment(t, resID, uuid.New().String(), 3200, "tok_synth_ok")
			s.sim.QueueCharge(acc.PaymentID,
				paymenttest.ChargeAction{VisibleDelay: time.Hour, DropAfterCommit: true},
				paymenttest.ChargeAction{Status: tc.status, ErrorCode: tc.errCode},
			)

			runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
				`SELECT status='uncertain' AND dispatch_count=1 AND uncertain_since IS NOT NULL FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
			s.resumePayment(t, acc.PaymentID)
			runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
				`SELECT status='uncertain' AND not_found_since IS NOT NULL AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, acc.PaymentID)

			s.execOne(t, `UPDATE app.payments
				SET not_found_since = now() - interval '1 minute',
					last_inquired_at = now() - interval '1 minute',
					last_dispatched_at = now() - interval '1 minute'
				WHERE payment_id=$1`, acc.PaymentID)
			s.resumePayment(t, acc.PaymentID)
			runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
				`SELECT status='uncertain' AND inquiry_count=2 AND last_error_code='payment_not_found' FROM app.payments WHERE payment_id=$1`, acc.PaymentID)

			s.resumePayment(t, acc.PaymentID)
			runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
				`SELECT p.status='needs_reconciliation' AND p.last_error_code='payment_reconciliation_required'
					AND p.decline_code IS NULL AND p.evidence_source IS NULL
					AND p.uncertain_since IS NOT NULL AND p.dispatch_count=2 AND j.state='cancelled'
					FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
					WHERE p.payment_id=$1`, acc.PaymentID)
			s.assertFacts(t, resID, 0, 0)
			s.assertCounts(t, resID, 2, 2, 1)
		})
	}
}

func (s *paymentSuite) testDirectPostChargeMismatchEscalatesWithoutSettling(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply func(paymentID string) string
	}{
		{
			name: "mismatched_currency",
			reply: func(paymentID string) string {
				return `{"id":"chg-direct-cur","merchant_ref":"` + paymentID + `","amount_minor":3900,"currency":"EUR","status":"succeeded"}`
			},
		},
		{
			name: "mismatched_amount",
			reply: func(paymentID string) string {
				return `{"id":"chg-direct-amt","merchant_ref":"` + paymentID + `","amount_minor":3901,"currency":"USD","status":"succeeded"}`
			},
		},
		{
			name: "mismatched_merchant_ref",
			reply: func(string) string {
				return `{"id":"chg-direct-ref","merchant_ref":"` + uuid.New().String() + `","amount_minor":3900,"currency":"USD","status":"succeeded"}`
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			resID := uuid.New().String()
			acc := s.startPayment(t, resID, uuid.New().String(), 3900, "tok_synth_ok")
			s.sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{RawReply: tc.reply(acc.PaymentID)})
			runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
				`SELECT p.status='needs_reconciliation' AND p.last_error_code='payment_conflict'
					AND p.provider_charge_id IS NULL AND p.outcome_event_id IS NULL
					AND p.evidence_source IS NULL AND p.uncertain_since IS NOT NULL
					AND p.dispatch_count=1 AND j.state='cancelled'
					FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
					WHERE p.payment_id=$1`, acc.PaymentID)
			s.assertFacts(t, resID, 0, 0)
		})
	}
}

func (s *paymentSuite) testKnownChargeIDInquiryNotFoundEscalatesAnd503StaysProcessing(t *testing.T) {
	t.Run("known_charge_404_escalates_to_conflict", func(t *testing.T) {
		ctx := t.Context()
		resID := uuid.New().String()
		acc := s.startPayment(t, resID, uuid.New().String(), 3300, "tok_synth_async")
		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
			`SELECT status='processing' AND provider_charge_id IS NOT NULL FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		var chargeID string
		check(t, s.payAdmin.QueryRow(ctx, `SELECT provider_charge_id FROM app.payments WHERE payment_id=$1`, acc.PaymentID).Scan(&chargeID))
		s.sim.QueueInquiry(chargeID, paymenttest.InquiryAction{Status: http.StatusNotFound, ErrorCode: "not_found"})
		s.resumePayment(t, acc.PaymentID)
		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
			`SELECT p.status='needs_reconciliation' AND p.last_error_code='payment_conflict'
				AND p.provider_charge_id=$2 AND p.not_found_since IS NULL
				AND p.dispatch_count=1 AND p.inquiry_count=1 AND j.state='cancelled'
				FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
				WHERE p.payment_id=$1`, acc.PaymentID, chargeID)
		s.assertFacts(t, resID, 0, 0)
	})

	t.Run("known_charge_503_keeps_processing_and_later_reconciles", func(t *testing.T) {
		ctx := t.Context()
		resID := uuid.New().String()
		acc := s.startPayment(t, resID, uuid.New().String(), 3400, "tok_synth_async")
		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
			`SELECT status='processing' AND provider_charge_id IS NOT NULL AND uncertain_since IS NULL FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		var chargeID string
		check(t, s.payAdmin.QueryRow(ctx, `SELECT provider_charge_id FROM app.payments WHERE payment_id=$1`, acc.PaymentID).Scan(&chargeID))
		s.sim.QueueInquiry(chargeID, paymenttest.InquiryAction{Status: http.StatusServiceUnavailable, ErrorCode: "upstream_down"})
		s.resumePayment(t, acc.PaymentID)
		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
			`SELECT p.status='processing' AND p.uncertain_since IS NULL AND p.provider_charge_id=$2
				AND p.last_error_code='payment_provider_unavailable' AND p.dispatch_count=1 AND p.inquiry_count=1
				AND j.state IN ('retryable', 'available')
				FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
				WHERE p.payment_id=$1`, acc.PaymentID, chargeID)
		s.assertFacts(t, resID, 0, 0)

		check(t, s.sim.SettleCharge(ctx, chargeID, "succeeded", ""))
		s.resumePayment(t, acc.PaymentID)
		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND provider_charge_id=$2 AND uncertain_since IS NULL
				AND dispatch_count=1 AND inquiry_count=2 AND evidence_source='provider_inquiry'
				FROM app.payments WHERE payment_id=$1`, acc.PaymentID, chargeID)
		s.assertFacts(t, resID, 1, 0)
	})

	t.Run("known_charge_503_on_final_attempt_escalates", func(t *testing.T) {
		ctx := t.Context()
		resID := uuid.New().String()
		acc := s.startPayment(t, resID, uuid.New().String(), 3450, "tok_synth_async")
		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
			`SELECT status='processing' AND provider_charge_id IS NOT NULL FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		var chargeID string
		check(t, s.payAdmin.QueryRow(ctx, `SELECT provider_charge_id FROM app.payments WHERE payment_id=$1`, acc.PaymentID).Scan(&chargeID))
		s.execOne(t, `UPDATE app.river_job SET max_attempts=2 WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
		s.sim.QueueInquiry(chargeID, paymenttest.InquiryAction{Status: http.StatusServiceUnavailable, ErrorCode: "upstream_down"})
		s.resumePayment(t, acc.PaymentID)
		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
			`SELECT p.status='needs_reconciliation' AND p.last_error_code='payment_provider_unavailable'
				AND p.provider_charge_id=$2 AND p.dispatch_count=1 AND p.inquiry_count=1 AND j.state='cancelled'
				FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
				WHERE p.payment_id=$1`, acc.PaymentID, chargeID)
		s.assertFacts(t, resID, 0, 0)
	})
}

func (s *paymentSuite) testWorkerDispatchCapSettleWaitAndPrepareTxGuards(t *testing.T) {
	t.Run("max_dispatch_attempts_blocks_extra_post", func(t *testing.T) {
		for _, tc := range []struct {
			name          string
			maxAttempts   int64
			dispatchCount int64
		}{
			{name: "explicit_cap_1", maxAttempts: 1, dispatchCount: 1},
			{name: "default_cap_2", maxAttempts: 0, dispatchCount: 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				resID, payID := s.seedPostLagUncertain(t, s.workerClient, 2600, tc.dispatchCount, "now() - interval '2 minutes'")
				runWorkerWithUntil(t, ctx, s.payAdmin, s.workerPool, &payworker.Worker{
					Pool:                s.workerPool,
					Provider:            s.workerClient,
					OnSettledTx:         payworker.RecordFactTx,
					CallTimeout:         2 * time.Second,
					DispatchSettleWait:  50 * time.Millisecond,
					MaxDispatchAttempts: tc.maxAttempts,
				}, `SELECT p.status='needs_reconciliation' AND p.dispatch_count=$2
					AND p.last_error_code='payment_reconciliation_required' AND j.state='cancelled'
					FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
					WHERE p.payment_id=$1`, payID, tc.dispatchCount)
				s.assertCounts(t, resID, 0, 0, 0)
				s.assertFacts(t, resID, 0, 0)
			})
		}
	})

	t.Run("dispatch_settle_wait_defers_in_flight_and_escalates_on_final_attempt", func(t *testing.T) {
		ctx := t.Context()
		resID, payID := s.seedPostLagUncertain(t, s.workerClient, 2700, 1, "clock_timestamp()")
		s.execOne(t, `UPDATE app.river_job SET max_attempts=2 WHERE args @> jsonb_build_object('payment_id', $1::text)`, payID)
		longSettleWorker := &payworker.Worker{
			Pool:               s.workerPool,
			Provider:           s.workerClient,
			OnSettledTx:        payworker.RecordFactTx,
			CallTimeout:        2 * time.Second,
			DispatchSettleWait: 5 * time.Minute,
		}
		runWorkerWithUntil(t, ctx, s.payAdmin, s.workerPool, longSettleWorker,
			`SELECT p.status='uncertain' AND p.dispatch_count=1 AND j.state IN ('retryable', 'available')
				AND j.attempt=1 AND j.errors[1]->>'error'='payment_in_flight'
				FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
				WHERE p.payment_id=$1`, payID)
		s.assertCounts(t, resID, 0, 0, 0)
		s.assertFacts(t, resID, 0, 0)

		s.resumePayment(t, payID)
		runWorkerWithUntil(t, ctx, s.payAdmin, s.workerPool, longSettleWorker,
			`SELECT p.status='needs_reconciliation' AND p.dispatch_count=1
				AND p.last_error_code='payment_reconciliation_required' AND j.state='cancelled' AND j.attempt=2
				FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
				WHERE p.payment_id=$1`, payID)
		s.assertCounts(t, resID, 0, 0, 0)
		s.assertFacts(t, resID, 0, 0)
	})

	t.Run("prepare_tx_fresh_decline_custom_and_default_code", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			given    string
			wantCode string
		}{
			{name: "custom_code", given: "reservation_cancelled", wantCode: "reservation_cancelled"},
			{name: "blank_defaults_to_ineligible", given: "  ", wantCode: "ineligible_before_dispatch"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				resID := uuid.New().String()
				acc := s.startPayment(t, resID, uuid.New().String(), 2800, "tok_synth_ok")
				runWorkerWithUntil(t, ctx, s.payAdmin, s.workerPool, &payworker.Worker{
					Pool:        s.workerPool,
					Provider:    s.workerClient,
					OnSettledTx: payworker.RecordFactTx,
					CallTimeout: 2 * time.Second,
					PrepareTx: func(context.Context, pgx.Tx, payworker.Payment) (payworker.Prepared, error) {
						return payworker.DeclineBeforeSend(tc.given), nil
					},
				}, `SELECT p.status='declined' AND p.decline_code=$2 AND p.evidence_source='pre_send_rejected'
					AND p.payment_token IS NULL AND j.state='completed'
					FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
					WHERE p.payment_id=$1`, acc.PaymentID, tc.wantCode)
				s.assertCounts(t, resID, 0, 0, 0)
				s.assertFacts(t, resID, 0, 1)
			})
		}
	})

	t.Run("prepare_tx_fresh_retry_redaction_and_token_fallback", func(t *testing.T) {
		ctx := t.Context()
		const secretMarker = "pg_secret_prepare_canary_99"
		resID := uuid.New().String()
		acc := s.startPayment(t, resID, uuid.New().String(), 2850, "tok_synth_ok")

		runWorkerWithUntil(t, ctx, s.payAdmin, s.workerPool, &payworker.Worker{
			Pool:        s.workerPool,
			Provider:    s.workerClient,
			OnSettledTx: payworker.RecordFactTx,
			CallTimeout: 2 * time.Second,
			PrepareTx: func(context.Context, pgx.Tx, payworker.Payment) (payworker.Prepared, error) {
				return payworker.RetryPrepare(errors.New(secretMarker)), nil
			},
		}, `SELECT status='retryable' AND last_error_code='payment_provider_unavailable' AND uncertain_since IS NULL
			FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		var leaked bool
		check(t, s.payAdmin.QueryRow(ctx, `SELECT EXISTS (
			SELECT FROM app.river_job, unnest(errors) AS e
			WHERE args @> jsonb_build_object('payment_id', $1::text) AND e::text LIKE $2
		)`, acc.PaymentID, "%"+secretMarker+"%").Scan(&leaked))
		if leaked {
			t.Fatal("raw PrepareTx RetryPrepare error leaked into app.river_job")
		}
		s.assertCounts(t, resID, 0, 0, 0)

		s.resumePayment(t, acc.PaymentID)
		runWorkerWithUntil(t, ctx, s.payAdmin, s.workerPool, &payworker.Worker{
			Pool:        s.workerPool,
			Provider:    s.workerClient,
			OnSettledTx: payworker.RecordFactTx,
			CallTimeout: 2 * time.Second,
			PrepareTx: func(context.Context, pgx.Tx, payworker.Payment) (payworker.Prepared, error) {
				return payworker.RetryPrepare(nil), nil
			},
		}, `SELECT status='retryable' AND last_error_code='payment_source_unavailable' AND uncertain_since IS NULL
			FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		s.assertCounts(t, resID, 0, 0, 0)

		var deadlineBounded atomic.Bool
		s.resumePayment(t, acc.PaymentID)
		runWorkerWithUntil(t, ctx, s.payAdmin, s.workerPool, &payworker.Worker{
			Pool:           s.workerPool,
			Provider:       s.workerClient,
			OnSettledTx:    payworker.RecordFactTx,
			PrepareTimeout: 600 * time.Millisecond,
			CallTimeout:    2 * time.Second,
			PrepareTx: func(prepCtx context.Context, _ pgx.Tx, _ payworker.Payment) (payworker.Prepared, error) {
				if dl, ok := prepCtx.Deadline(); ok && time.Until(dl) <= 700*time.Millisecond {
					deadlineBounded.Store(true)
				}
				return payworker.Ready(""), nil
			},
		}, `SELECT status='succeeded' AND evidence_source='provider_direct' AND dispatch_count=1
			FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		if !deadlineBounded.Load() {
			t.Fatal("PrepareTx context was not bounded by PrepareTimeout")
		}
		s.assertCounts(t, resID, 1, 0, 1)
		s.assertFacts(t, resID, 1, 0)
	})

	t.Run("prepare_tx_post_uncertain_ineligible_and_retry_guards", func(t *testing.T) {
		ctx := t.Context()
		resInel, payInel := s.seedPostLagUncertain(t, s.workerClient, 2900, 1, "now() - interval '2 minutes'")
		runWorkerWithUntil(t, ctx, s.payAdmin, s.workerPool, &payworker.Worker{
			Pool:               s.workerPool,
			Provider:           s.workerClient,
			OnSettledTx:        payworker.RecordFactTx,
			CallTimeout:        2 * time.Second,
			DispatchSettleWait: 50 * time.Millisecond,
			PrepareTx: func(context.Context, pgx.Tx, payworker.Payment) (payworker.Prepared, error) {
				return payworker.DeclineBeforeSend("reservation_expired"), nil
			},
		}, `SELECT p.status='needs_reconciliation' AND p.last_error_code='payment_reconciliation_required'
			AND p.decline_code IS NULL AND p.dispatch_count=1 AND j.state='cancelled'
			FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
			WHERE p.payment_id=$1`, payInel)
		s.assertCounts(t, resInel, 0, 0, 0)
		s.assertFacts(t, resInel, 0, 0)

		resRetry, payRetry := s.seedPostLagUncertain(t, s.workerClient, 2950, 1, "now() - interval '2 minutes'")
		s.execOne(t, `UPDATE app.river_job SET max_attempts=2 WHERE args @> jsonb_build_object('payment_id', $1::text)`, payRetry)
		retryWorker := &payworker.Worker{
			Pool:               s.workerPool,
			Provider:           s.workerClient,
			OnSettledTx:        payworker.RecordFactTx,
			CallTimeout:        2 * time.Second,
			DispatchSettleWait: 50 * time.Millisecond,
			PrepareTx: func(context.Context, pgx.Tx, payworker.Payment) (payworker.Prepared, error) {
				return payworker.RetryPrepare(payenqueue.ErrSourceUnavailable), nil
			},
		}
		runWorkerWithUntil(t, ctx, s.payAdmin, s.workerPool, retryWorker,
			`SELECT p.status='uncertain' AND p.last_error_code='payment_source_unavailable'
				AND p.dispatch_count=1 AND p.inquiry_count=2 AND j.state IN ('retryable', 'available') AND j.attempt=1
				FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
				WHERE p.payment_id=$1`, payRetry)
		s.resumePayment(t, payRetry)
		runWorkerWithUntil(t, ctx, s.payAdmin, s.workerPool, retryWorker,
			`SELECT p.status='needs_reconciliation' AND p.last_error_code='payment_not_found'
				AND p.dispatch_count=1 AND p.inquiry_count=3 AND j.state='cancelled' AND j.attempt=2
				FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
				WHERE p.payment_id=$1`, payRetry)
		s.assertCounts(t, resRetry, 0, 0, 0)
		s.assertFacts(t, resRetry, 0, 0)

		resRetryFinal, payRetryFinal := s.seedPostLagUncertain(t, s.workerClient, 2975, 1, "now() - interval '2 minutes'")
		s.execOne(t, `UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('payment_id', $1::text)`, payRetryFinal)
		runWorkerWithUntil(t, ctx, s.payAdmin, s.workerPool, retryWorker,
			`SELECT p.status='needs_reconciliation' AND p.last_error_code='payment_source_unavailable'
				AND p.dispatch_count=1 AND p.inquiry_count=2 AND j.state='cancelled' AND j.attempt=1
				FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
				WHERE p.payment_id=$1`, payRetryFinal)
		s.assertCounts(t, resRetryFinal, 0, 0, 0)
		s.assertFacts(t, resRetryFinal, 0, 0)
	})
}
