//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/examples/payments/provider"
	payrecover "example.com/backend/examples/payments/recover"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/safelog/safelogtest"
	"example.com/backend/tests/fixtures/paymenttest"
	"example.com/backend/tests/fixtures/probe"
)

func (s *paymentSuite) testLegacyChargeRequiresExactVerifiedReference(t *testing.T) {
	ctx := t.Context()
	resID := uuid.New().String()
	acc := s.startPayment(t, resID, uuid.New().String(), 4200, "tok_synth_ok")
	const legacyID = `chg\legacy`
	s.sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{ChargeID: legacyID})
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='uncertain' AND dispatch_count=1 AND provider_charge_id IS NULL FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
	s.assertCounts(t, resID, 1, 0, 1)
	s.assertFacts(t, resID, 0, 0)

	handler := payrecover.Handler{
		Provider: s.workerClient, Verify: s.opClient.VerifyCharge, OnSettledTx: payworker.RecordFactTx,
		DispatchSettleWait: time.Millisecond,
	}
	baseline, err := payrecover.Inspect(ctx, s.workerPool, acc.PaymentID, handler)
	check(t, err)
	if baseline.JobAttempt != 1 || baseline.JobState == "running" {
		t.Fatalf("unexpected first attempt state %q, attempt %d", baseline.JobState, baseline.JobAttempt)
	}
	approval := payrecover.Approval{
		ID: uuid.New().String(), PaymentID: acc.PaymentID, Action: payrecover.ActionConfirmSucceeded,
		Actor: "ops-pay", Reason: "reconcile stored charge against provider ledger",
		ExpectedStatus: "uncertain", ExpectedDispatchCount: 1, ExpectedJobState: baseline.JobState, ExpectedJobAttempt: 1,
		ProviderName: "simpay", ProviderChargeID: legacyID, RequireProviderCheck: true,
	}
	if _, err := payrecover.Run(ctx, s.workerPool, approval, handler); !errors.Is(err, payrecover.ErrIneligible) {
		t.Fatalf("cannot introduce an unusable ID in recovery, got %v", err)
	}
	s.assertFacts(t, resID, 0, 0)

	s.execOne(t, `UPDATE app.payments SET status='processing', provider_name='simpay',
		provider_charge_id=$2, payment_token=NULL, uncertain_since=NULL, last_error_code=NULL WHERE payment_id=$1`, acc.PaymentID, legacyID)
	s.resumePayment(t, acc.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT p.status='needs_reconciliation' AND p.provider_charge_id=$2 AND j.state='cancelled'
			FROM app.payments p JOIN app.river_job j ON j.id=p.river_job_id WHERE p.payment_id=$1`, acc.PaymentID, legacyID)
	approval.ExpectedStatus, approval.ExpectedInquiryCount = "needs_reconciliation", 1
	approval.ExpectedJobState, approval.ExpectedJobAttempt = "cancelled", 2
	noRef := s.sim.OperatorConfig()
	noRef.DisableLookupByRef = true
	disabled := s.newProviderClient(t, noRef)
	blocked := handler
	blocked.Verify = disabled.VerifyCharge
	if _, err := payrecover.Run(ctx, s.workerPool, approval, blocked); err == nil {
		t.Fatal("confirmed a legacy ID while reference lookup was disabled")
	}
	s.assertCounts(t, resID, 1, 1, 1)
	s.sim.QueueInquiry(acc.PaymentID,
		paymenttest.InquiryAction{MismatchAmount: true},
		paymenttest.InquiryAction{RawReply: `{"charges":[{"id":"other","merchant_ref":"` + acc.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded"}]}`},
	)
	for range 2 {
		if _, err := payrecover.Run(ctx, s.workerPool, approval, handler); !errors.Is(err, payrecover.ErrIneligible) {
			t.Fatalf("accepted conflicting evidence: %v", err)
		}
		s.assertFacts(t, resID, 0, 0)
	}
	rep, err := payrecover.Run(ctx, s.workerPool, approval, handler)
	check(t, err)
	if rep.Status != "succeeded" || rep.ProviderChargeID != legacyID || rep.EvidenceSource != payworker.EvidenceOperatorVerified ||
		len(rep.Decisions) != 1 || rep.Decisions[0].VerificationMode != payrecover.VerificationProviderRetrieved {
		t.Fatalf("unexpected recovery report: %+v", rep)
	}
	replayed, err := payrecover.Run(ctx, s.workerPool, approval, handler)
	check(t, err)
	if !replayed.AlreadyApplied {
		t.Fatal("expected an audited decision replay")
	}
	s.assertCounts(t, resID, 1, 4, 1)
	s.assertFacts(t, resID, 1, 0)
}

func (s *paymentSuite) testGuardsForScopeDriftExpiredWindowZeroCapabilityKeyRotationAndLostTx0Commit(t *testing.T) {
	ctx := t.Context()
	logs := safelogtest.Capture(t)

	resScope := uuid.New().String()
	accScope := s.startPayment(t, resScope, uuid.New().String(), 1100, "tok_synth_ok")
	s.sim.QueueCharge(accScope.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='uncertain' FROM app.payments WHERE payment_id=$1`, accScope.PaymentID)
	otherAcctCfg := s.sim.Config()
	otherAcctCfg.AccountID = "other-merchant-99"
	otherAcctClient := s.newProviderClient(t, otherAcctCfg)
	s.resumePayment(t, accScope.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, otherAcctClient, 50*time.Millisecond,
		`SELECT status='needs_reconciliation' AND last_error_code='payment_reconciliation_required' FROM app.payments WHERE payment_id=$1`, accScope.PaymentID)
	s.assertCounts(t, resScope, 1, 0, 1)

	resZero := uuid.New().String()
	accZero := s.startPayment(t, resZero, uuid.New().String(), 1200, "tok_synth_ok")
	zeroCfg := s.sim.Config()
	zeroCfg.DisableIdempotency = true
	zeroCfg.DisableLookupByRef = true
	zeroClient := s.newProviderClient(t, zeroCfg)
	s.sim.QueueCharge(accZero.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, zeroClient, 50*time.Millisecond,
		`SELECT status='needs_reconciliation' AND dispatch_count=1 AND inquiry_count=0 FROM app.payments WHERE payment_id=$1`, accZero.PaymentID)
	s.assertCounts(t, resZero, 1, 0, 1)
	s.assertFacts(t, resZero, 0, 0)

	resExpired := uuid.New().String()
	accExpired := s.startPayment(t, resExpired, uuid.New().String(), 1300, "tok_synth_ok")
	s.sim.QueueCharge(accExpired.PaymentID, paymenttest.ChargeAction{Status: http.StatusInternalServerError, ErrorCode: "internal"})
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, accExpired.PaymentID)
	s.execOne(t, `UPDATE app.payments SET uncertain_since = now() - interval '23 hours',
		not_found_since = now() - interval '1 minute', last_inquired_at = now() - interval '30 seconds',
		last_error_code = 'payment_not_found', inquiry_count = 2 WHERE payment_id=$1`, accExpired.PaymentID)
	s.resumePayment(t, accExpired.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='needs_reconciliation' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, accExpired.PaymentID)
	s.assertCounts(t, resExpired, 1, 0, 0)
	s.assertFacts(t, resExpired, 0, 0)

	rotSim := paymenttest.Start(t, s.provPool)
	rotClient := s.newProviderClient(t, rotSim.Config())
	resRotate := uuid.New().String()
	accRotate := s.startPayment(t, resRotate, uuid.New().String(), 1400, "tok_synth_ok")
	rotSim.QueueCharge(accRotate.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, rotClient, 50*time.Millisecond,
		`SELECT status='uncertain' FROM app.payments WHERE payment_id=$1`, accRotate.PaymentID)
	rotatedKey := rotSim.RotateAPIKey(t)
	rotatedClient := s.newProviderClient(t, rotSim.Config())
	s.resumePayment(t, accRotate.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, rotatedClient, 50*time.Millisecond,
		`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, accRotate.PaymentID)
	s.assertCounts(t, resRotate, 1, 1, 1)

	resCommitDrop, orderCommitDrop := uuid.New().String(), uuid.New().String()
	commitKey := uuid.New().String()
	commitHook := &commitTracer{}
	gate, tp := s.openGatedPool(t, "payments_app", false, commitHook)
	commitHook.onCommit = gate.Hold
	gatedSvc, err := svc.New(tp)
	check(t, err)
	gatedServe, liveServe := s.mountLocal(t, gatedSvc, s.actor), s.mountLocal(t, s.paySvc, s.actor)
	commitBody, err := json.Marshal(svc.StartRequest{
		ReservationID: resCommitDrop, OrderID: orderCommitDrop, AmountMinor: 1500, Currency: "USD", PaymentToken: "tok_synth_ok",
	})
	check(t, err)
	lostRec := httptest.NewRecorder()
	var wg sync.WaitGroup
	wg.Go(func() {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/payments", bytes.NewReader(commitBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", `"`+commitKey+`"`)
		gatedServe(lostRec, req)
	})
	t.Cleanup(func() {
		gate.Drop()
		wg.Wait()
	})
	gate.Wait(t)
	var committedID string
	check(t, s.payAdmin.QueryRow(ctx, `SELECT response->>'payment_id' FROM app.request_receipt WHERE idempotency_key = $1`, commitKey).Scan(&committedID))
	gate.Drop()
	wg.Wait()
	var lostProb struct {
		Code string `json:"code"`
	}
	if lostRec.Code != http.StatusInternalServerError || lostRec.Header().Get("Location") != "" ||
		json.Unmarshal(lostRec.Body.Bytes(), &lostProb) != nil || lostProb.Code != "outcome_unknown" ||
		strings.Contains(lostRec.Body.String(), committedID) {
		t.Fatalf("lost Tx 0 commit HTTP = %d loc=%q body=%s, want 500 outcome_unknown without Location or ID",
			lostRec.Code, lostRec.Header().Get("Location"), lostRec.Body.String())
	}
	replayReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/payments", bytes.NewReader(commitBody))
	replayReq.Header.Set("Content-Type", "application/json")
	replayReq.Header.Set("Idempotency-Key", `"`+commitKey+`"`)
	replayRec := httptest.NewRecorder()
	liveServe(replayRec, replayReq)
	if replayRec.Code != http.StatusAccepted || replayRec.Header().Get("Location") != "/v1/payments/"+committedID {
		t.Fatalf("retry after lost Tx 0 commit HTTP = %d loc=%q body=%s, want 202 for %s",
			replayRec.Code, replayRec.Header().Get("Location"), replayRec.Body.String(), committedID)
	}

	var leakedInDB bool
	check(t, s.payAdmin.QueryRow(ctx, `SELECT EXISTS (
		SELECT FROM app.river_job, unnest(errors) AS e
		WHERE e::text LIKE '%tok_synth_%' OR e::text LIKE $1 OR e::text LIKE $2 OR e::text LIKE $3
	) OR EXISTS (
		SELECT FROM app.river_job WHERE args::text LIKE '%tok_synth_%'
	) OR EXISTS (
		SELECT FROM app.request_receipt WHERE intent::text LIKE '%tok_synth_%' OR response::text LIKE '%tok_synth_%'
	)`, "%"+s.sim.APIKey+"%", "%"+rotSim.APIKey+"%", "%"+rotatedKey+"%").Scan(&leakedInDB))
	if leakedInDB || strings.Contains(logs.String(), rotatedKey) || strings.Contains(logs.String(), rotSim.APIKey) || strings.Contains(logs.String(), "tok_synth_") {
		t.Fatal("sensitive secret or token leaked into database tables or logs")
	}
}

func (s *paymentSuite) testExpiredRetryAfterLastProviderRefusal(t *testing.T) {
	ctx := t.Context()
	resID := uuid.New().String()
	acc := s.startPayment(t, resID, uuid.New().String(), 1200, "tok_synth_ok")
	s.sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{Status: http.StatusTooManyRequests})
	s.execOne(t, `UPDATE app.river_job SET max_attempts=1 WHERE args->>'payment_id'=$1`, acc.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT EXISTS (SELECT FROM app.payments p JOIN app.river_job j ON j.id=p.river_job_id
			WHERE p.payment_id=$1 AND p.status='retryable' AND p.dispatch_count=1
			AND p.uncertain_since IS NULL AND j.state='discarded')`, acc.PaymentID)
	s.execOne(t, `UPDATE app.payments SET pay_by=now()-interval '1 minute' WHERE payment_id=$1`, acc.PaymentID)
	h := payrecover.Handler{Provider: s.workerClient, OnSettledTx: payworker.RecordFactTx}
	a := payrecover.Approval{
		ID: uuid.New().String(), PaymentID: acc.PaymentID, Action: payrecover.ActionConfirmDeclined,
		Actor: "ops-pay", Reason: "last attempt rate limited", EvidenceRef: "rate-limit", DeclineCode: "expired",
		ExpectedStatus: "retryable", ExpectedDispatchCount: 1, ExpectedJobState: "discarded", ExpectedJobAttempt: 1,
	}
	if _, err := payrecover.Run(ctx, s.workerPool, a, h); !errors.Is(err, payrecover.ErrIneligible) {
		t.Fatalf("manual disposition after dispatch: %v", err)
	}
	s.assertFacts(t, resID, 0, 0)
	a.Action, a.DeclineCode, a.Budget = payrecover.ActionRetryPreDispatch, "", 1
	_, err := payrecover.Run(ctx, s.workerPool, a, h)
	check(t, err)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT p.status='declined' AND p.decline_code='expired_before_dispatch' AND j.state='completed'
			FROM app.payments p JOIN app.river_job j ON j.id=p.river_job_id WHERE p.payment_id=$1`, acc.PaymentID)
	s.assertCounts(t, resID, 1, 0, 0)
	s.assertFacts(t, resID, 0, 1)
}

func (s *paymentSuite) testEdgeCasesAndRegressionGuards(t *testing.T) {
	ctx := t.Context()
	recHandler := payrecover.Handler{
		Provider:           s.workerClient,
		Verify:             s.opClient.VerifyCharge,
		OnSettledTx:        payworker.RecordFactTx,
		CheckAccess:        payworker.CheckFactAccess,
		DispatchSettleWait: 10 * time.Millisecond,
	}
	check(t, payrecover.CheckAccess(ctx, s.workerPool))
	check(t, payworker.CheckFactAccess(ctx, s.workerPool))

	resDeadEnd, orderDeadEnd := uuid.New().String(), uuid.New().String()
	accDeadEnd := s.startPayment(t, resDeadEnd, orderDeadEnd, 1600, "tok_synth_ok")
	if _, err := s.paySvc.GetPayment(ctx, svc.Actor{TenantID: uuid.New().String(), PrincipalID: s.actor.PrincipalID}, accDeadEnd.PaymentID); !errors.Is(err, svc.ErrNotFound) {
		t.Fatalf("cross-tenant GetPayment got %v, want ErrNotFound", err)
	}
	s.execOne(t, `UPDATE app.payments SET status='retryable', pay_by = now() - interval '1 minute' WHERE payment_id=$1`, accDeadEnd.PaymentID)
	s.execOne(t, `UPDATE app.river_job SET state='discarded', attempt=10, finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accDeadEnd.PaymentID)
	deadEndRep, err := payrecover.Run(ctx, s.workerPool, payrecover.Approval{
		ID: uuid.New().String(), PaymentID: accDeadEnd.PaymentID, Action: payrecover.ActionConfirmDeclined,
		Actor: "ops-pay", Reason: "pre-send discarded past pay_by",
		EvidenceRef: "inc-presend-deadend", ExpectedStatus: "retryable", ExpectedDispatchCount: 0,
		ExpectedInquiryCount: 0, ExpectedJobState: "discarded", ExpectedJobAttempt: 10,
		DeclineCode: "expired_before_dispatch",
	}, recHandler)
	check(t, err)
	if deadEndRep.Status != "declined" || !deadEndRep.Closed {
		t.Fatalf("unexpected pre-send dead-end recovery report: %+v", deadEndRep)
	}
	s.assertFacts(t, resDeadEnd, 0, 1)
	if _, _, err := s.paySvc.StartPayment(ctx, s.actor, uuid.New().String(), svc.StartRequest{
		ReservationID: resDeadEnd, OrderID: orderDeadEnd, AmountMinor: 1600, Currency: "USD", PaymentToken: "tok_synth_ok",
	}); !errors.Is(err, svc.ErrConflict) {
		t.Fatalf("second payment on pre-send declined reservation got %v, want svc.ErrConflict", err)
	}

	resProcConflict := uuid.New().String()
	accProcConflict := s.startPayment(t, resProcConflict, uuid.New().String(), 1800, "tok_synth_async")
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='processing' AND provider_charge_id IS NOT NULL FROM app.payments WHERE payment_id=$1`, accProcConflict.PaymentID)
	chargesProcConflict, err := s.sim.ChargesForReference(ctx, accProcConflict.PaymentID)
	check(t, err)
	s.execOne(t, `UPDATE app.river_job SET state='cancelled', finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accProcConflict.PaymentID)
	if _, err := payrecover.Run(ctx, s.workerPool, payrecover.Approval{
		ID: uuid.New().String(), PaymentID: accProcConflict.PaymentID, Action: payrecover.ActionConfirmSucceeded,
		Actor: "ops-pay", Reason: "wrong charge id must conflict", EvidenceRef: "inc-wrong-chg",
		ExpectedStatus: "processing", ExpectedDispatchCount: 1, ExpectedInquiryCount: 0,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 1,
		ProviderName: "simpay", ProviderChargeID: "chg_other_999",
	}, recHandler); !errors.Is(err, payrecover.ErrConflict) {
		t.Fatalf("overwriting existing provider_charge_id got %v, want ErrConflict", err)
	}
	decision := payrecover.Approval{
		ID: uuid.New().String(), PaymentID: accProcConflict.PaymentID, Action: payrecover.ActionConfirmDeclined,
		Actor: "ops-pay", Reason: "reported decline while provider is processing", EvidenceRef: "inc-async-dec",
		ExpectedStatus: "processing", ExpectedDispatchCount: 1, ExpectedInquiryCount: 0,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 1, DeclineCode: "async_declined",
	}
	for _, action := range []string{payrecover.ActionConfirmDeclined, payrecover.ActionConfirmSucceeded} {
		t.Run("processing_"+action, func(t *testing.T) {
			a := decision
			a.Action = action
			a.ID = uuid.New().String()
			if action == payrecover.ActionConfirmSucceeded {
				a.ProviderName, a.ProviderChargeID, a.DeclineCode = "simpay", chargesProcConflict[0].ID, ""
			}
			if _, err := payrecover.Run(t.Context(), s.workerPool, a, recHandler); !errors.Is(err, payrecover.ErrIneligible) {
				t.Fatalf("unverified %s on a processing charge returned %v", action, err)
			}
			s.assertFacts(t, resProcConflict, 0, 0)
		})
	}
	decision.RequireProviderCheck = true
	decision.ProviderName, decision.ProviderChargeID = "simpay", chargesProcConflict[0].ID
	if _, err := payrecover.Run(ctx, s.workerPool, decision, recHandler); !errors.Is(err, payrecover.ErrIneligible) {
		t.Fatalf("processing is not a verified decline: %v", err)
	}
	s.assertFacts(t, resProcConflict, 0, 0)
	var decisions int
	check(t, s.payAdmin.QueryRow(ctx, "SELECT count(*) FROM app.payment_recovery WHERE payment_id=$1", decision.PaymentID).Scan(&decisions))
	if decisions != 0 {
		t.Fatalf("unconfirmed decisions persisted: %d", decisions)
	}
	check(t, s.sim.SettleCharge(ctx, decision.ProviderChargeID, "succeeded", ""))
	decision.Action, decision.DeclineCode = payrecover.ActionConfirmSucceeded, ""
	decision.ID, decision.Reason = uuid.New().String(), "verified after processing"
	confirmed, err := payrecover.Run(ctx, s.workerPool, decision, recHandler)
	check(t, err)
	if confirmed.Status != "succeeded" {
		t.Fatalf("verified settlement was not recorded: %s", confirmed.Status)
	}
	s.assertFacts(t, resProcConflict, 1, 0)
	var factChargeID string
	check(t, s.payAdmin.QueryRow(ctx, `SELECT COALESCE(provider_charge_id, '') FROM app.payment_facts WHERE payment_id=$1`, accProcConflict.PaymentID).Scan(&factChargeID))
	if factChargeID != chargesProcConflict[0].ID {
		t.Fatalf("payment_facts lost provider_charge_id: got %q want %q", factChargeID, chargesProcConflict[0].ID)
	}

	resZeroProc := uuid.New().String()
	accZeroProc := s.startPayment(t, resZeroProc, uuid.New().String(), 1950, "tok_synth_async")
	noLookupCfg := s.sim.Config()
	noLookupCfg.DisableLookupByRef = true
	noLookupCfg.DisableIdempotency = true
	noLookupClient := s.newProviderClient(t, noLookupCfg)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, noLookupClient, 50*time.Millisecond,
		`SELECT status='processing' AND provider_charge_id IS NOT NULL FROM app.payments WHERE payment_id=$1`, accZeroProc.PaymentID)
	zeroCharges, err := s.sim.ChargesForReference(ctx, accZeroProc.PaymentID)
	check(t, err)
	check(t, s.sim.SettleCharge(ctx, zeroCharges[0].ID, "succeeded", ""))
	s.resumePayment(t, accZeroProc.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, noLookupClient, 50*time.Millisecond,
		`SELECT status='succeeded' AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, accZeroProc.PaymentID)
	s.assertFacts(t, resZeroProc, 1, 0)

	resNoLookupReq := uuid.New().String()
	accNoLookupReq := s.startPayment(t, resNoLookupReq, uuid.New().String(), 2050, "tok_synth_ok")
	s.sim.QueueCharge(accNoLookupReq.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, noLookupClient, 50*time.Millisecond,
		`SELECT status='needs_reconciliation' FROM app.payments WHERE payment_id=$1`, accNoLookupReq.PaymentID)
	if _, err := payrecover.Run(ctx, s.workerPool, payrecover.Approval{
		ID: uuid.New().String(), PaymentID: accNoLookupReq.PaymentID, Action: payrecover.ActionRequeueInquiry,
		Actor: "ops-pay", Reason: "must fail without LookupByReference",
		ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 0,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 1, Budget: 1,
	}, payrecover.Handler{Provider: noLookupClient, DispatchSettleWait: 10 * time.Millisecond}); !errors.Is(err, payrecover.ErrIneligible) {
		t.Fatalf("requeue_inquiry without LookupByReference got %v, want ErrIneligible", err)
	}

	resPreSend400 := uuid.New().String()
	accPreSend400 := s.startPayment(t, resPreSend400, uuid.New().String(), 2150, "tok_synth_ok")
	s.sim.QueueCharge(accPreSend400.PaymentID, paymenttest.ChargeAction{Status: http.StatusBadRequest, ErrorCode: "invalid_card"})
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='declined' AND evidence_source='pre_send_rejected' AND payment_token IS NULL FROM app.payments WHERE payment_id=$1`, accPreSend400.PaymentID)
	s.assertFacts(t, resPreSend400, 0, 1)

	resMismatch := uuid.New().String()
	accMismatch := s.startPayment(t, resMismatch, uuid.New().String(), 2350, "tok_synth_ok")
	s.sim.QueueCharge(accMismatch.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
	s.sim.QueueInquiry(accMismatch.PaymentID, paymenttest.InquiryAction{MismatchAmount: true})
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='uncertain' FROM app.payments WHERE payment_id=$1`, accMismatch.PaymentID)
	s.resumePayment(t, accMismatch.PaymentID)
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='needs_reconciliation' AND last_error_code='payment_conflict' FROM app.payments WHERE payment_id=$1`, accMismatch.PaymentID)
	s.assertFacts(t, resMismatch, 0, 0)

	resTx2Drop := uuid.New().String()
	accTx2Drop := s.startPayment(t, resTx2Drop, uuid.New().String(), 2450, "tok_synth_ok")
	tx2Gate := s.cluster.Gate(t, "payments_worker")
	tx2BasePool := openWorkerPool(t, "payments", tx2Gate.Config)
	directAddr := net.JoinHostPort(s.workerPool.Config().ConnConfig.Host, strconv.Itoa(int(s.workerPool.Config().ConnConfig.Port)))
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
	tx2CommitStarted := make(chan struct{})
	signalCommit2 := sync.OnceFunc(func() { close(tx2CommitStarted) })
	tx2Cfg.ConnConfig.Tracer = &nthCommitTracer{target: 2, onMatch: func() {
		tx2Gate.Hold()
		signalCommit2()
	}}
	tx2Pool, err := pgxpool.NewWithConfig(ctx, tx2Cfg)
	check(t, err)
	t.Cleanup(tx2Pool.Close)
	rTx2 := jobs.NewRegistry()
	rTx2.SetStopBudget(payworker.DefaultSoftStop, payworker.DefaultDrain)
	jobs.Register(rTx2, payenqueue.Queue, 1, &payworker.Worker{
		Pool:        tx2Pool,
		Provider:    s.workerClient,
		OnSettledTx: payworker.RecordFactTx,
		CallTimeout: 2 * time.Second,
	})
	tx2Done, tx2Err, stopTx2 := startBackground(t, ctx, func(runCtx context.Context) error {
		return jobs.Run(runCtx, s.workerPool, rTx2)
	})
	t.Cleanup(tx2Gate.Drop)
	select {
	case <-tx2CommitStarted:
	case <-tx2Done:
		t.Fatalf("tx2 worker exited before commit 2: %v", tx2Err())
	case <-time.After(15 * time.Second):
		t.Fatal("Tx 2 commit gate did not trigger")
	}
	tx2Gate.Wait(t)
	tx2Gate.Drop()
	awaitSQLOrDone(t, ctx, s.payAdmin, tx2Done, tx2Err, 15*time.Second, 20*time.Millisecond, `SELECT p.status='succeeded' AND j.state='completed' AND j.attempt=1 AND array_length(j.errors, 1) IS NULL
		FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
		WHERE p.payment_id=$1`, accTx2Drop.PaymentID)
	check(t, stopTx2())
	s.assertFacts(t, resTx2Drop, 1, 0)
	s.assertCounts(t, resTx2Drop, 1, 0, 1)
}

func (s *paymentSuite) testReviewDefectRegressions(t *testing.T) {
	caps := s.workerClient.Capabilities()

	for _, legacy := range []bool{false, true} {
		name := "interruptedPostLagInquiryMustRunGetNotPost"
		if legacy {
			name = "legacyInterruptedInquiryWithStaleNotFound"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			resID := uuid.New().String()
			acc := s.startPayment(t, resID, uuid.New().String(), 4100, "tok_synth_ok")
			s.sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{
				VisibleDelay:    time.Hour,
				DropAfterCommit: true,
			})
			runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
				`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
			s.resumePayment(t, acc.PaymentID)
			runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
				`SELECT status='uncertain' AND not_found_since IS NOT NULL AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, acc.PaymentID)

			s.execOne(t, `UPDATE app.payments
				SET not_found_since = now() - interval '1 minute',
					last_inquired_at = now() - interval '1 minute',
					last_dispatched_at = now() - interval '1 minute'
				WHERE payment_id=$1`, acc.PaymentID)
			charges, err := s.sim.ChargesForReference(ctx, acc.PaymentID)
			check(t, err)
			check(t, s.sim.MakeVisible(ctx, charges[0].ID))

			if legacy {
				s.execOne(t, `UPDATE app.payments
					SET status='reconciling', active_attempt_id=$2, inquiry_count=inquiry_count+1, last_inquired_at=now()
					WHERE payment_id=$1`, acc.PaymentID, uuid.New().String())
				s.resumePayment(t, acc.PaymentID)
			} else {
				started := make(chan struct{})
				s.sim.QueueInquiry(acc.PaymentID, paymenttest.InquiryAction{HoldUntilDisconnect: started})
				configPath := s.writeWorkerConfig(t, s.sim.Config())
				s.resumePayment(t, acc.PaymentID)
				child := probe.StartProcess(t, probe.ProcessConfig{}, s.workerBin, "-f", configPath)
				select {
				case <-started:
				case <-child.Done():
					t.Fatalf("worker exited before querying provider: %v\n%s", child.Wait(), child.Output())
				case <-time.After(15 * time.Second):
					t.Fatalf("worker never queried provider: %s", child.Output())
				}
				check(t, child.Kill())
				_ = child.Wait()
				var interrupted bool
				check(t, s.payAdmin.QueryRow(ctx, `SELECT status='reconciling' AND last_error_code IS NULL
					AND active_attempt_id IS NOT NULL AND inquiry_count=2 AND dispatch_count=1
					FROM app.payments WHERE payment_id=$1`, acc.PaymentID).Scan(&interrupted))
				if !interrupted {
					t.Fatal("inquiry was not interrupted between claim and result")
				}
				s.assertFacts(t, resID, 0, 0)
				s.assertCounts(t, resID, 1, 2, 1)
				_, err = s.payAdmin.Exec(ctx, `UPDATE app.river_leader SET expires_at = now() - interval '1 second'`)
				check(t, err)
				s.reclaimPaymentJob(t, acc.PaymentID)
			}

			runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
				`SELECT status='succeeded' FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
			var dispatchCount, inquiryCount int64
			var evidence string
			check(t, s.payAdmin.QueryRow(ctx, `SELECT dispatch_count, inquiry_count, evidence_source FROM app.payments WHERE payment_id=$1`, acc.PaymentID).
				Scan(&dispatchCount, &inquiryCount, &evidence))
			if dispatchCount != 1 || evidence != payworker.EvidenceProviderInquiry {
				t.Fatalf("interrupted post-lag inquiry triggered POST: dispatch=%d inquiry=%d evidence=%q", dispatchCount, inquiryCount, evidence)
			}
			if legacy {
				s.assertCounts(t, resID, 1, 2, 1)
			} else {
				s.assertCounts(t, resID, 1, 3, 1)
			}
			s.assertFacts(t, resID, 1, 0)
		})
	}

	t.Run("requeueInquiryNeverSendsPostWhenWorkerDisablesLookupByRef", func(t *testing.T) {
		ctx := t.Context()
		resID := uuid.New().String()
		acc := s.startPayment(t, resID, uuid.New().String(), 4200, "tok_synth_ok")
		preparedOut, err := s.workerClient.PrepareCharge(provider.ChargeRequest{
			PaymentID: acc.PaymentID, ReservationID: resID, AmountMinor: 4200, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		s.execOne(t, `UPDATE app.payments
			SET status='needs_reconciliation', dedupe_scope=$2, request_sha256=$3, dispatch_count=1,
				first_dispatched_at=now() - interval '1 minute', last_dispatched_at=now() - interval '1 minute',
				uncertain_since=now() - interval '1 minute', last_error_code='payment_reconciliation_required',
				finalized_at=now() - interval '30 seconds'
			WHERE payment_id=$1`, acc.PaymentID, caps.DedupeScope, preparedOut.RequestSHA256[:])
		s.execOne(t, `UPDATE app.river_job SET state='cancelled', attempt=2, max_attempts=10, finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)

		recRep, err := payrecover.Run(ctx, s.workerPool, payrecover.Approval{
			ID: uuid.New().String(), PaymentID: acc.PaymentID, Action: payrecover.ActionRequeueInquiry,
			Actor: "ops-pay", Reason: "check provider status only",
			ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 0,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2, Budget: 1,
		}, payrecover.Handler{Provider: s.workerClient, DispatchSettleWait: 10 * time.Millisecond})
		check(t, err)
		if recRep.Status != "uncertain" || recRep.JobState != "available" || recRep.JobMaxAttempts != 3 {
			t.Fatalf("unexpected requeue_inquiry report: %+v", recRep)
		}

		noLookupCfg := s.sim.Config()
		noLookupCfg.DisableLookupByRef = true
		noLookupCfg.DisableIdempotency = false
		noLookupWorker := s.newProviderClient(t, noLookupCfg)

		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, noLookupWorker, 50*time.Millisecond,
			`SELECT p.status='needs_reconciliation' AND j.state='cancelled'
				FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
				WHERE p.payment_id=$1`, acc.PaymentID)
		s.assertCounts(t, resID, 0, 0, 0)
		s.assertFacts(t, resID, 0, 0)

		resKnownID := uuid.New().String()
		accKnown := s.startPayment(t, resKnownID, uuid.New().String(), 4250, "tok_synth_async")
		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, noLookupWorker, 50*time.Millisecond,
			`SELECT status='processing' AND provider_charge_id IS NOT NULL FROM app.payments WHERE payment_id=$1`, accKnown.PaymentID)
		knownCharges, err := s.sim.ChargesForReference(ctx, accKnown.PaymentID)
		check(t, err)
		check(t, s.sim.SettleCharge(ctx, knownCharges[0].ID, "succeeded", ""))
		s.execOne(t, `UPDATE app.river_job SET state='cancelled', finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accKnown.PaymentID)
		knownRep, err := payrecover.Run(ctx, s.workerPool, payrecover.Approval{
			ID: uuid.New().String(), PaymentID: accKnown.PaymentID, Action: payrecover.ActionRequeueInquiry,
			Actor: "ops-pay", Reason: "poll known provider charge id",
			ExpectedStatus: "processing", ExpectedDispatchCount: 1, ExpectedInquiryCount: 0,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 1, Budget: 1,
		}, payrecover.Handler{Provider: noLookupWorker, DispatchSettleWait: 10 * time.Millisecond})
		check(t, err)
		if knownRep.Status != "processing" || knownRep.JobState != "available" || knownRep.JobMaxAttempts != 2 {
			t.Fatalf("unexpected known-id requeue_inquiry report: %+v", knownRep)
		}
		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, noLookupWorker, 50*time.Millisecond,
			`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=1 FROM app.payments WHERE payment_id=$1`, accKnown.PaymentID)
		s.assertCounts(t, resKnownID, 1, 1, 1)
		s.assertFacts(t, resKnownID, 1, 0)

		resSingleInq := uuid.New().String()
		accSingleInq := s.startPayment(t, resSingleInq, uuid.New().String(), 4275, "tok_synth_ok")
		outSingleInq, err := s.workerClient.PrepareCharge(provider.ChargeRequest{
			PaymentID: accSingleInq.PaymentID, ReservationID: resSingleInq, AmountMinor: 4275, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		s.execOne(t, `UPDATE app.payments
			SET status='needs_reconciliation', dedupe_scope=$2, request_sha256=$3, dispatch_count=1, inquiry_count=2,
				first_dispatched_at=now() - interval '1 minute', last_dispatched_at=now() - interval '1 minute',
				uncertain_since=now() - interval '1 minute', not_found_since=now() - interval '1 minute',
				last_inquired_at=now() - interval '30 seconds', last_error_code='payment_not_found',
				finalized_at=now() - interval '20 seconds'
			WHERE payment_id=$1`, accSingleInq.PaymentID, caps.DedupeScope, outSingleInq.RequestSHA256[:])
		s.execOne(t, `UPDATE app.river_job SET state='cancelled', attempt=2, max_attempts=10, finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accSingleInq.PaymentID)
		singleRep, err := payrecover.Run(ctx, s.workerPool, payrecover.Approval{
			ID: uuid.New().String(), PaymentID: accSingleInq.PaymentID, Action: payrecover.ActionRequeueInquiry,
			Actor: "ops-pay", Reason: "single inquiry check must never escalate to POST",
			ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 2,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2, Budget: 1,
		}, payrecover.Handler{Provider: s.workerClient, DispatchSettleWait: 10 * time.Millisecond})
		check(t, err)
		if singleRep.Status != "uncertain" || singleRep.JobState != "available" || singleRep.JobMaxAttempts != 3 || singleRep.NotFoundSince != nil {
			t.Fatalf("unexpected single-inquiry requeue report: %+v", singleRep)
		}
		runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
			`SELECT p.status='needs_reconciliation' AND p.dispatch_count=1 AND p.inquiry_count=3 AND j.state='cancelled'
				FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
				WHERE p.payment_id=$1`, accSingleInq.PaymentID)
		s.assertCounts(t, resSingleInq, 0, 0, 0)
		inqsSingle, err := s.sim.InquiriesForReference(ctx, accSingleInq.PaymentID)
		check(t, err)
		if inqsSingle != 1 {
			t.Fatalf("expected exactly 1 provider status inquiry after requeue_inquiry, got %d", inqsSingle)
		}
		s.assertFacts(t, resSingleInq, 0, 0)
	})

	t.Run("unrelatedReceiptTableLockReturns503AndLeavesNoState", func(t *testing.T) {
		ctx := t.Context()
		mounted := s.mountLocal(t, s.paySvc, s.actor)

		var beforeJobs int
		check(t, s.payAdmin.QueryRow(ctx, `SELECT count(*) FROM app.river_job`).Scan(&beforeJobs))

		locker := connectAdmin(t, ctx, s.cluster.AdminDSN("payments"))
		lockTx, err := locker.Begin(ctx)
		check(t, err)
		t.Cleanup(func() { _ = postgres.Rollback(t.Context(), lockTx) })
		_, err = lockTx.Exec(ctx, `LOCK TABLE app.request_receipt IN EXCLUSIVE MODE`)
		check(t, err)

		resID := uuid.New().String()
		idemKey := uuid.New().String()
		payload, err := json.Marshal(map[string]any{
			"reservation_id": resID,
			"order_id":       uuid.New().String(),
			"amount_minor":   4300,
			"currency":       "USD",
			"payment_token":  "tok_synth_ok",
		})
		check(t, err)
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/payments", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", `"`+idemKey+`"`)
		rec := httptest.NewRecorder()
		mounted(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("unrelated receipt lock status=%d body=%s, want 503", rec.Code, rec.Body.String())
		}

		var receipts, payments, afterJobs, orphanJobs int
		check(t, s.payAdmin.QueryRow(ctx, `SELECT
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

		req2 := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/payments", bytes.NewReader(payload))
		req2.Header.Set("Content-Type", "application/json")
		req2.Header.Set("Idempotency-Key", `"`+idemKey+`"`)
		rec2 := httptest.NewRecorder()
		mounted(rec2, req2)
		if rec2.Code != http.StatusAccepted {
			t.Fatalf("retry after lock release status=%d body=%s, want 202", rec2.Code, rec2.Body.String())
		}
	})

	t.Run("realHTTPTimeoutAfterCommitAndExpiredPayByReconcilesSucceeded", func(t *testing.T) {
		ctx := t.Context()
		resID := uuid.New().String()
		orderID := uuid.New().String()
		acc := s.startPayment(t, resID, orderID, 4900, "tok_synth_ok")

		committed := make(chan struct{})
		s.sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{
			Committed:        committed,
			DelayAfterCommit: 5 * time.Second,
		})

		shortProv := s.sim.Config()
		shortProv.RequestTimeoutMillis = 300
		shortWorkerCfgPath := s.writeWorkerConfig(t, shortProv)

		w1 := probe.StartProcess(t, probe.ProcessConfig{}, s.workerBin, "-f", shortWorkerCfgPath)
		t.Cleanup(func() {
			if t.Failed() {
				t.Logf("worker1 logs:\n%s", w1.Output())
			}
		})

		select {
		case <-committed:
		case <-w1.Done():
			t.Fatalf("worker1 exited before provider committed delayed charge: %v\n%s", w1.Wait(), w1.Output())
		case <-time.After(15 * time.Second):
			t.Fatalf("provider did not commit delayed charge; worker logs:\n%s", w1.Output())
		}

		awaitSQLOrDone(t, ctx, s.payAdmin, w1.Done(), w1.Wait, 10*time.Second, 10*time.Millisecond,
			`SELECT status='uncertain' AND provider_charge_id IS NULL AND last_error_code='payment_unconfirmed' AND dispatch_count=1
				FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		check(t, w1.Kill())
		_ = w1.Wait()
		s.assertCounts(t, resID, 1, 0, 1)
		s.assertFacts(t, resID, 0, 0)

		s.execOne(t, `UPDATE app.payments SET pay_by = now() - interval '1 minute' WHERE payment_id=$1`, acc.PaymentID)
		_, err := s.payAdmin.Exec(ctx, `UPDATE app.river_leader SET expires_at = now() - interval '1 second'`)
		check(t, err)
		s.reclaimPaymentJob(t, acc.PaymentID)

		normalWorkerCfgPath := s.writeWorkerConfig(t, s.sim.Config())
		w2 := probe.StartProcess(t, probe.ProcessConfig{}, s.workerBin, "-f", normalWorkerCfgPath)
		t.Cleanup(func() {
			if t.Failed() {
				t.Logf("worker2 logs:\n%s", w2.Output())
			}
		})

		awaitSQLOrDone(t, ctx, s.payAdmin, w2.Done(), w2.Wait, 15*time.Second, 25*time.Millisecond,
			`SELECT status='succeeded' AND evidence_source='provider_inquiry' AND dispatch_count=1 AND inquiry_count=1 AND payment_token IS NULL
				FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		s.assertCounts(t, resID, 1, 1, 1)
		s.assertFacts(t, resID, 1, 0)
	})
}

func (s *paymentSuite) testDecisionHistoryOrderDistinctFieldsReplayAndConflict(t *testing.T) {
	ctx := t.Context()
	recHandler := payrecover.Handler{Provider: s.workerClient, OnSettledTx: payworker.RecordFactTx}

	resID, orderID := uuid.New().String(), uuid.New().String()
	acc := s.startPayment(t, resID, orderID, 1900, "tok_synth_ok")

	emptyRep, err := payrecover.Inspect(ctx, s.workerPool, acc.PaymentID, recHandler)
	check(t, err)
	if emptyRep.Decisions != nil || emptyRep.OperatorRequeues != 0 {
		t.Fatalf("expected empty decision history, got %+v", emptyRep)
	}

	s.execOne(t, `UPDATE app.payments SET status='retryable' WHERE payment_id=$1`, acc.PaymentID)
	s.execOne(t, `UPDATE app.river_job SET state='discarded', attempt=2, finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)

	firstApp := payrecover.Approval{
		ID: uuid.New().String(), PaymentID: acc.PaymentID, Action: payrecover.ActionRetryPreDispatch,
		Actor: "ops-first", Reason: "restore gateway credentials",
		ExpectedStatus: "retryable", ExpectedDispatchCount: 0, ExpectedInquiryCount: 0,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 1,
	}
	firstRep, err := payrecover.Run(ctx, s.workerPool, firstApp, recHandler)
	check(t, err)
	if firstRep.OperatorRequeues != 1 || len(firstRep.Decisions) != 1 ||
		firstRep.Decisions[0].DecisionID != firstApp.ID ||
		firstRep.Decisions[0].Actor != firstApp.Actor ||
		firstRep.Decisions[0].Reason != firstApp.Reason {
		t.Fatalf("unexpected first payment decision report: %+v", firstRep)
	}
	firstReplay, err := payrecover.Run(ctx, s.workerPool, firstApp, recHandler)
	check(t, err)
	if !firstReplay.AlreadyApplied || firstReplay.OperatorRequeues != 1 || len(firstReplay.Decisions) != 1 {
		t.Fatalf("unexpected first payment replay report: %+v", firstReplay)
	}
	swappedFirst := firstApp
	swappedFirst.Actor, swappedFirst.Reason = firstApp.Reason, firstApp.Actor
	if _, err := payrecover.Run(ctx, s.workerPool, swappedFirst, recHandler); !errors.Is(err, payrecover.ErrConflict) {
		t.Fatalf("swapped actor/reason on first payment replay returned %v, want ErrConflict", err)
	}

	s.execOne(t, `UPDATE app.payments SET status='retryable', pay_by = now() - interval '1 minute' WHERE payment_id=$1`, acc.PaymentID)
	s.execOne(t, `UPDATE app.river_job SET state='discarded', attempt=3, finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)

	secondApp := payrecover.Approval{
		ID: uuid.New().String(), PaymentID: acc.PaymentID, Action: payrecover.ActionConfirmDeclined,
		Actor: "ops-second", Reason: "expired before dispatch",
		EvidenceRef: "inc-history-2", ExpectedStatus: "retryable",
		ExpectedDispatchCount: 0, ExpectedInquiryCount: 0,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 3,
		DeclineCode: "expired_before_dispatch",
	}
	secondRep, err := payrecover.Run(ctx, s.workerPool, secondApp, recHandler)
	check(t, err)
	if secondRep.Status != "declined" || secondRep.OperatorRequeues != 1 || len(secondRep.Decisions) != 2 {
		t.Fatalf("unexpected second payment decision report: %+v", secondRep)
	}

	inspected, err := payrecover.Inspect(ctx, s.workerPool, acc.PaymentID, recHandler)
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

	secondReplay, err := payrecover.Run(ctx, s.workerPool, secondApp, recHandler)
	check(t, err)
	if !secondReplay.AlreadyApplied || secondReplay.OperatorRequeues != 1 || len(secondReplay.Decisions) != 2 {
		t.Fatalf("unexpected second payment replay report: %+v", secondReplay)
	}
	swappedSecond := secondApp
	swappedSecond.Actor, swappedSecond.Reason = secondApp.Reason, secondApp.Actor
	if _, err := payrecover.Run(ctx, s.workerPool, swappedSecond, recHandler); !errors.Is(err, payrecover.ErrConflict) {
		t.Fatalf("swapped actor/reason on second payment replay returned %v, want ErrConflict", err)
	}
}

func (s *paymentSuite) testRecoveryReplaySettledTransitionProviderRedactionAndInterrupt(t *testing.T) {
	ctx := t.Context()
	const providerMarker = "private-payment-provider-response-marker"
	recHandler := payrecover.Handler{
		Provider:           s.workerClient,
		Verify:             s.opClient.VerifyCharge,
		OnSettledTx:        payworker.RecordFactTx,
		CheckAccess:        payworker.CheckFactAccess,
		DispatchSettleWait: 10 * time.Millisecond,
	}

	resID, _, payRecID, _ := s.startEscalatedPayment(t, s.workerClient, 2, paymenttest.ChargeAction{DropAfterCommit: true})
	charges, err := s.sim.ChargesForReference(ctx, payRecID)
	check(t, err)
	if len(charges) != 1 {
		t.Fatalf("expected 1 charge, got %d", len(charges))
	}

	if _, err := payrecover.Run(ctx, s.workerPool, payrecover.Approval{
		ID: uuid.New().String(), PaymentID: payRecID, Action: payrecover.ActionConfirmSucceeded,
		Actor: "ops-pay", Reason: "unverified new success must fail", EvidenceRef: "inc-unverified",
		ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ProviderName: "simpay", ProviderChargeID: charges[0].ID, RequireProviderCheck: false,
	}, recHandler); !errors.Is(err, payrecover.ErrIneligible) {
		t.Fatalf("unverified new transition to succeeded got %v, want ErrIneligible", err)
	}
	s.assertFacts(t, resID, 0, 0)
	s.assertCounts(t, resID, 1, 1, 1)

	confirmApp := payrecover.Approval{
		ID: uuid.New().String(), PaymentID: payRecID, Action: payrecover.ActionConfirmSucceeded,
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

	failURL, failCAPath, failKeyPath := startTLSProviderStub(t, "op-secret-"+providerMarker, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"` + providerMarker + `"}`))
	}))
	badCfgPath := filepath.Join(dir, "bad-provider.json")
	badCfgRaw, err := json.Marshal(map[string]any{
		"Postgres":     s.workerCfg,
		"Operator":     "ops-pay",
		"ApprovalFile": approvalPath,
		"Provider":     s.sim.Config(),
		"OperatorProvider": map[string]any{
			"BaseURL":    failURL,
			"AccountID":  s.sim.AccountID,
			"APIKeyFile": failKeyPath,
			"CAFile":     failCAPath,
		},
		"DispatchSettleWaitMillis": 10,
	})
	check(t, err)
	check(t, os.WriteFile(badCfgPath, badCfgRaw, 0o600))

	var stdout, stderr bytes.Buffer
	failCmd := exec.CommandContext(ctx, s.recoverBin, "-f", badCfgPath)
	failCmd.Stdout, failCmd.Stderr = &stdout, &stderr
	failErr := failCmd.Run()
	failExit, ok := errors.AsType[*exec.ExitError](failErr)
	if !ok || failExit.ExitCode() != 1 || stdout.Len() != 0 ||
		strings.TrimSpace(stderr.String()) != payrecover.ErrUnavailable.Error() ||
		strings.Contains(stderr.String(), providerMarker) {
		t.Fatalf("failing payment provider binary: err=%v stdout=%q stderr=%q", failErr, stdout.String(), stderr.String())
	}

	blockStarted := make(chan struct{})
	signalBlockStarted := sync.OnceFunc(func() { close(blockStarted) })
	blockRelease := make(chan struct{})
	releaseBlock := sync.OnceFunc(func() { close(blockRelease) })
	blockURL, blockCAPath, blockKeyPath := startTLSProviderStub(t, "op-secret-"+providerMarker, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		signalBlockStarted()
		select {
		case <-blockRelease:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(releaseBlock)
	blockCfgPath := filepath.Join(dir, "block-provider.json")
	blockCfgRaw, err := json.Marshal(map[string]any{
		"Postgres":     s.workerCfg,
		"Operator":     "ops-pay",
		"ApprovalFile": approvalPath,
		"Provider":     s.sim.Config(),
		"OperatorProvider": map[string]any{
			"BaseURL":    blockURL,
			"AccountID":  s.sim.AccountID,
			"APIKeyFile": blockKeyPath,
			"CAFile":     blockCAPath,
		},
		"DispatchSettleWaitMillis": 10,
	})
	check(t, err)
	check(t, os.WriteFile(blockCfgPath, blockCfgRaw, 0o600))

	intProc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 10 * time.Second}, s.recoverBin, "-f", blockCfgPath)
	select {
	case <-blockStarted:
	case <-intProc.Done():
		t.Fatalf("payment-recover exited before reaching blocking provider: err=%v stderr=%q", intProc.Wait(), intProc.Stderr())
	case <-time.After(5 * time.Second):
		t.Fatalf("payment-recover did not reach blocking provider; stderr=%q", intProc.Stderr())
	}
	intErr := intProc.Stop()
	intCode, hasCode := intProc.ExitCode()
	if intErr == nil || !hasCode || intCode != 1 || intProc.Stdout() != "" ||
		strings.TrimSpace(intProc.Stderr()) != payrecover.ErrUnavailable.Error() ||
		strings.Contains(intProc.Stderr(), "Got signal") || strings.Contains(intProc.Stderr(), "shutting down...") {
		t.Fatalf("interrupted payment-recover: err=%v code=(%d,%v) stdout=%q stderr=%q", intErr, intCode, hasCode, intProc.Stdout(), intProc.Stderr())
	}
	var decisionsAfterInterrupt int
	check(t, s.payAdmin.QueryRow(ctx, `SELECT count(*) FROM app.payment_recovery WHERE payment_id=$1`, payRecID).Scan(&decisionsAfterInterrupt))
	if decisionsAfterInterrupt != 0 {
		t.Fatalf("interrupted payment recovery persisted %d decisions", decisionsAfterInterrupt)
	}
	s.assertFacts(t, resID, 0, 0)

	okCfgPath := filepath.Join(dir, "ok.json")
	okCfgRaw, err := json.Marshal(map[string]any{
		"Postgres":                 s.workerCfg,
		"Operator":                 "ops-pay",
		"ApprovalFile":             approvalPath,
		"Provider":                 s.sim.Config(),
		"OperatorProvider":         s.sim.OperatorConfig(),
		"DispatchSettleWaitMillis": 10,
	})
	check(t, err)
	check(t, os.WriteFile(okCfgPath, okCfgRaw, 0o600))

	stdout.Reset()
	stderr.Reset()
	okCmd := exec.CommandContext(ctx, s.recoverBin, "-f", okCfgPath)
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
	s.assertFacts(t, resID, 1, 0)
	s.assertCounts(t, resID, 1, 2, 1)

	offlineHandler := recHandler
	offlineHandler.Verify = func(context.Context, string, string) (provider.VerifiedCharge, error) {
		t.Fatal("Verify must not be called when replaying an already committed decision_id")
		return provider.VerifiedCharge{}, nil
	}
	replayed, err := payrecover.Run(ctx, s.workerPool, confirmApp, offlineHandler)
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
		"Postgres":                 s.workerCfg,
		"Operator":                 "ops-pay",
		"ApprovalFile":             mutatedPath,
		"Provider":                 s.sim.Config(),
		"OperatorProvider":         s.sim.OperatorConfig(),
		"DispatchSettleWaitMillis": 10,
	})
	check(t, err)
	check(t, os.WriteFile(mutatedCfgPath, mutatedCfgRaw, 0o600))
	stdout.Reset()
	stderr.Reset()
	conflictCmd := exec.CommandContext(ctx, s.recoverBin, "-f", mutatedCfgPath)
	conflictCmd.Stdout, conflictCmd.Stderr = &stdout, &stderr
	conflictErr := conflictCmd.Run()
	conflictExit, ok := errors.AsType[*exec.ExitError](conflictErr)
	if !ok || conflictExit.ExitCode() != 1 || stdout.Len() != 0 ||
		strings.TrimSpace(stderr.String()) != payrecover.ErrConflict.Error() {
		t.Fatalf("modified same decision_id binary: err=%v stdout=%q stderr=%q", conflictErr, stdout.String(), stderr.String())
	}

	alreadySettledSame, err := payrecover.Run(ctx, s.workerPool, payrecover.Approval{
		ID: uuid.New().String(), PaymentID: payRecID, Action: payrecover.ActionConfirmSucceeded,
		Actor: "ops-pay", Reason: "new approval on already settled payment", EvidenceRef: "inc-settled-check",
		ExpectedStatus: "succeeded", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ProviderName: "simpay", ProviderChargeID: charges[0].ID, RequireProviderCheck: false,
	}, offlineHandler)
	check(t, err)
	if !alreadySettledSame.AlreadyApplied || alreadySettledSame.Status != "succeeded" || len(alreadySettledSame.Decisions) != 1 {
		t.Fatalf("unexpected new approval on already settled payment: %+v", alreadySettledSame)
	}

	if _, err := payrecover.Run(ctx, s.workerPool, payrecover.Approval{
		ID: uuid.New().String(), PaymentID: payRecID, Action: payrecover.ActionConfirmSucceeded,
		Actor: "ops-pay", Reason: "conflicting charge id on settled payment", EvidenceRef: "inc-settled-conflict",
		ExpectedStatus: "succeeded", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ProviderName: "simpay", ProviderChargeID: "chg_other_conflict", RequireProviderCheck: false,
	}, offlineHandler); !errors.Is(err, payrecover.ErrConflict) {
		t.Fatalf("conflicting charge on settled payment got %v, want ErrConflict", err)
	}

	var decisionRows int
	check(t, s.payAdmin.QueryRow(ctx, `SELECT count(*) FROM app.payment_recovery WHERE payment_id=$1`, payRecID).Scan(&decisionRows))
	if decisionRows != 1 {
		t.Fatalf("expected 1 payment_recovery row after replay and settled checks, got %d", decisionRows)
	}
	s.assertFacts(t, resID, 1, 0)
	s.assertCounts(t, resID, 1, 2, 1)
}

func (s *paymentSuite) testRecordFactTxNullMatrixUTCAndIdempotentReplay(t *testing.T) {
	ctx := t.Context()
	plus3 := time.FixedZone("UTC+3", 3*3600)
	insertPaymentRow := func(tb *testing.T, resID string, orderID *string) string {
		tb.Helper()
		payID := uuid.New().String()
		_, err := s.payAdmin.Exec(ctx, `INSERT INTO app.payments
			(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency, pay_by, status)
			VALUES ($1, $2, $3, $4, $5, 1250, 'USD', now() + interval '1 hour', 'pending')`,
			payID, s.actor.TenantID, s.actor.PrincipalID, resID, orderID)
		check(tb, err)
		return payID
	}
	record := func(tb *testing.T, o payworker.Outcome) {
		tb.Helper()
		tx, err := s.workerPool.Begin(ctx)
		check(tb, err)
		defer func() { _ = postgres.Rollback(ctx, tx) }()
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
		check(tb, s.payAdmin.QueryRow(ctx, `SELECT count(*) FROM app.payment_facts WHERE payment_id=$1`, payID).Scan(&count))
		var row factRow
		check(tb, s.payAdmin.QueryRow(ctx, `SELECT event_id::text, tenant_id::text, order_id::text, outcome,
			provider_name, provider_charge_id, decline_code, evidence_source, decided_at
			FROM app.payment_facts WHERE payment_id=$1`, payID).Scan(
			&row.eventID, &row.tenantID, &row.orderID, &row.outcome,
			&row.providerName, &row.providerChargeID, &row.declineCode, &row.evidenceSource, &row.decidedAt))
		return count, row
	}

	orderSucc := uuid.New().String()
	resSucc := uuid.New().String()
	paySucc := insertPaymentRow(t, resSucc, new(orderSucc))
	decidedSucc := time.Date(2026, 12, 23, 14, 15, 16, 123456000, plus3)
	evSucc := uuid.New().String()
	record(t, payworker.Outcome{
		EventID:          evSucc,
		TenantID:         s.actor.TenantID,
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
		EventID:        uuid.New().String(),
		TenantID:       s.actor.TenantID,
		PaymentID:      paySucc,
		ReservationID:  resSucc,
		OrderID:        orderSucc,
		Status:         provider.StatusDeclined,
		DeclineCode:    "duplicate_ignored",
		EvidenceSource: payworker.EvidenceOperatorAsserted,
		DecidedAt:      decidedSucc.Add(time.Minute),
	})
	count, gotSucc := readFact(t, paySucc)
	if count != 1 || gotSucc.eventID != evSucc || gotSucc.tenantID != s.actor.TenantID ||
		gotSucc.orderID == nil || *gotSucc.orderID != orderSucc ||
		gotSucc.outcome != "succeeded" ||
		gotSucc.providerName == nil || *gotSucc.providerName != "simpay" ||
		gotSucc.providerChargeID == nil || *gotSucc.providerChargeID != "chg_fact_succ" ||
		gotSucc.declineCode != nil ||
		gotSucc.evidenceSource != payworker.EvidenceProviderDirect ||
		!gotSucc.decidedAt.UTC().Equal(decidedSucc.UTC()) {
		t.Fatalf("unexpected succeeded fact after replay: count=%d row=%+v", count, gotSucc)
	}

	resNulls := uuid.New().String()
	payNulls := insertPaymentRow(t, resNulls, nil)
	decidedNulls := time.Date(2026, 12, 23, 15, 16, 17, 654321000, plus3)
	evNulls := uuid.New().String()
	record(t, payworker.Outcome{
		EventID:        evNulls,
		TenantID:       s.actor.TenantID,
		PaymentID:      payNulls,
		ReservationID:  resNulls,
		Status:         provider.StatusDeclined,
		DeclineCode:    "expired_before_dispatch",
		EvidenceSource: payworker.EvidencePreSendRejected,
		DecidedAt:      decidedNulls,
	})
	count, gotNulls := readFact(t, payNulls)
	if count != 1 || gotNulls.eventID != evNulls || gotNulls.tenantID != s.actor.TenantID ||
		gotNulls.orderID != nil || gotNulls.outcome != "declined" ||
		gotNulls.providerName != nil || gotNulls.providerChargeID != nil ||
		gotNulls.declineCode == nil || *gotNulls.declineCode != "expired_before_dispatch" ||
		gotNulls.evidenceSource != payworker.EvidencePreSendRejected ||
		!gotNulls.decidedAt.UTC().Equal(decidedNulls.UTC()) {
		t.Fatalf("unexpected declined NULL-optional fact: count=%d row=%+v", count, gotNulls)
	}

	orderDecl := uuid.New().String()
	resDecl := uuid.New().String()
	payDecl := insertPaymentRow(t, resDecl, new(orderDecl))
	decidedDecl := time.Date(2026, 12, 23, 16, 17, 18, 111222000, plus3)
	evDecl := uuid.New().String()
	record(t, payworker.Outcome{
		EventID:          evDecl,
		TenantID:         s.actor.TenantID,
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
	if count != 1 || gotDecl.eventID != evDecl || gotDecl.tenantID != s.actor.TenantID ||
		gotDecl.orderID == nil || *gotDecl.orderID != orderDecl ||
		gotDecl.outcome != "declined" ||
		gotDecl.providerName == nil || *gotDecl.providerName != "simpay" ||
		gotDecl.providerChargeID == nil || *gotDecl.providerChargeID != "chg_fact_decl" ||
		gotDecl.declineCode == nil || *gotDecl.declineCode != "insufficient_funds" ||
		gotDecl.evidenceSource != payworker.EvidenceProviderInquiry ||
		!gotDecl.decidedAt.UTC().Equal(decidedDecl.UTC()) {
		t.Fatalf("unexpected declined populated-optional fact: count=%d row=%+v", count, gotDecl)
	}
}

func (s *paymentSuite) testRequeueInquiryCapPreDispatchBudgetRaceAndLostCommitReplay(t *testing.T) {
	ctx := t.Context()
	recHandler := s.recoverHandler(s.workerClient)
	decisionCount := func(paymentID string) int {
		var n int
		check(t, s.payAdmin.QueryRow(ctx, "SELECT count(*) FROM app.payment_recovery WHERE payment_id=$1", paymentID).Scan(&n))
		return n
	}

	resCap, _, payCap, jobCap := s.startEscalatedPayment(t, s.workerClient, 10, paymenttest.ChargeAction{DropAfterCommit: true})
	inspected, err := payrecover.Inspect(ctx, s.workerPool, payCap, recHandler)
	check(t, err)
	if inspected.ScopeMatches == nil || !*inspected.ScopeMatches || inspected.WithinDedupeWindow == nil || !*inspected.WithinDedupeWindow || inspected.Closed {
		t.Fatalf("unexpected inspect diagnostics: %+v", inspected)
	}
	rep, err := payrecover.Run(ctx, s.workerPool, payrecover.Approval{
		ID: uuid.New().String(), PaymentID: payCap, Action: payrecover.ActionRequeueInquiry,
		Actor: "ops-pay", Reason: "exactly one additional inquiry",
		ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2, Budget: 1,
	}, recHandler)
	check(t, err)
	if rep.Status != "uncertain" || rep.JobState != "available" || rep.JobAttempt != 2 || rep.JobMaxAttempts != 3 {
		t.Fatalf("requeue_inquiry did not cap max_attempts to attempt+1: %+v", rep)
	}
	s.sim.QueueInquiry(payCap, paymenttest.InquiryAction{Status: http.StatusServiceUnavailable, ErrorCode: "still_down"})
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT p.status='needs_reconciliation' AND p.inquiry_count=2 AND j.state='cancelled' AND j.attempt=3 AND j.max_attempts=3
			FROM app.payments p JOIN app.river_job j ON j.id=$2 WHERE p.payment_id=$1`, payCap, jobCap)
	s.assertCounts(t, resCap, 1, 2, 1)
	s.assertFacts(t, resCap, 0, 0)

	resPre := uuid.New().String()
	accPre := s.startPayment(t, resPre, uuid.New().String(), 3700, "tok_synth_ok")
	s.execOne(t, `UPDATE app.payments SET status='retryable' WHERE payment_id=$1`, accPre.PaymentID)
	s.execOne(t, `UPDATE app.river_job SET state='discarded', attempt=2, max_attempts=10, finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accPre.PaymentID)
	preRep, err := payrecover.Run(ctx, s.workerPool, payrecover.Approval{
		ID: uuid.New().String(), PaymentID: accPre.PaymentID, Action: payrecover.ActionRetryPreDispatch,
		Actor: "ops-pay", Reason: "pre-dispatch keeps configured attempt budget",
		ExpectedStatus: "retryable", ExpectedDispatchCount: 0, ExpectedInquiryCount: 0,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 1,
	}, recHandler)
	check(t, err)
	if preRep.JobState != "available" || preRep.JobAttempt != 2 || preRep.JobMaxAttempts != 10 {
		t.Fatalf("retry_pre_dispatch altered max_attempts: %+v", preRep)
	}
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='succeeded' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, accPre.PaymentID)
	s.assertCounts(t, resPre, 1, 0, 1)
	s.assertFacts(t, resPre, 1, 0)

	resRace, _, payRace, jobRace := s.startEscalatedPayment(t, s.workerClient, 10, paymenttest.ChargeAction{DropAfterCommit: true})
	barrier := make(chan struct{})
	openBarrier := sync.OnceFunc(func() { close(barrier) })
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for _, actorName := range []string{"ops-a", "ops-b"} {
		wg.Go(func() {
			<-barrier
			_, runErr := payrecover.Run(ctx, s.workerPool, payrecover.Approval{
				ID: uuid.New().String(), PaymentID: payRace, Action: payrecover.ActionRequeueInquiry,
				Actor: actorName, Reason: "concurrent requeue inquiry",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 2, Budget: 1,
			}, recHandler)
			errs <- runErr
		})
	}
	t.Cleanup(func() {
		openBarrier()
		wg.Wait()
	})
	openBarrier()
	wg.Wait()
	err1, err2 := <-errs, <-errs
	oneWon := (err1 == nil && errors.Is(err2, payrecover.ErrIneligible)) ||
		(err2 == nil && errors.Is(err1, payrecover.ErrIneligible))
	if !oneWon {
		t.Fatalf("concurrent requeue race: err1=%v err2=%v", err1, err2)
	}
	var raceOK bool
	check(t, s.payAdmin.QueryRow(ctx, `SELECT p.status='uncertain' AND j.state='available' AND j.attempt=2 AND j.max_attempts=3 AND j.finalized_at IS NULL
		FROM app.payments p JOIN app.river_job j ON j.id=$2 WHERE p.payment_id=$1`, payRace, jobRace).Scan(&raceOK))
	if !raceOK || decisionCount(payRace) != 1 {
		t.Fatalf("unexpected concurrent requeue state: ok=%v decisions=%d", raceOK, decisionCount(payRace))
	}
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=2 FROM app.payments WHERE payment_id=$1`, payRace)
	s.assertCounts(t, resRace, 1, 2, 1)
	s.assertFacts(t, resRace, 1, 0)

	resLost, _, payLost, jobLost := s.startEscalatedPayment(t, s.workerClient, 10, paymenttest.ChargeAction{DropAfterCommit: true})
	lostApproval := payrecover.Approval{
		ID: uuid.New().String(), PaymentID: payLost, Action: payrecover.ActionRequeueInquiry,
		Actor: "ops-pay", Reason: "requeue with lost commit reply",
		ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2, Budget: 1,
	}
	commitHook := &commitTracer{}
	gate, tracedPool := s.openGatedPool(t, "payments_worker", true, commitHook)
	commitHook.onCommit = gate.Hold
	done := make(chan error, 1)
	go func() {
		_, runErr := payrecover.Run(ctx, tracedPool, lostApproval, recHandler)
		done <- runErr
	}()
	waitGate := sync.OnceValue(func() error { return <-done })
	t.Cleanup(func() {
		gate.Drop()
		_ = waitGate()
	})
	gate.Wait(t)
	gate.Drop()
	if err := waitGate(); !errors.Is(err, payrecover.ErrOutcomeUnknown) {
		t.Fatalf("lost requeue commit returned %v, want ErrOutcomeUnknown", err)
	}
	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT p.status='succeeded' AND p.dispatch_count=1 AND p.inquiry_count=2 AND j.state='completed' AND j.attempt=3 AND j.max_attempts=3
			FROM app.payments p JOIN app.river_job j ON j.id=$2 WHERE p.payment_id=$1`, payLost, jobLost)
	replayed, err := payrecover.Run(ctx, s.workerPool, lostApproval, recHandler)
	check(t, err)
	if !replayed.AlreadyApplied || replayed.Status != "succeeded" || replayed.JobState != "completed" || replayed.OperatorRequeues != 1 {
		t.Fatalf("replay of completed requeue returned unexpected report: %+v", replayed)
	}
	altered := lostApproval
	altered.Reason = "altered reason with same decision_id"
	if _, err := payrecover.Run(ctx, s.workerPool, altered, recHandler); !errors.Is(err, payrecover.ErrConflict) {
		t.Fatalf("altered decision with same ID returned %v, want ErrConflict", err)
	}
	s.assertCounts(t, resLost, 1, 2, 1)
	s.assertFacts(t, resLost, 1, 0)
}

func (s *paymentSuite) testConnectionOwnershipAndCommitAbort(t *testing.T) {
	ctx := t.Context()
	oneCfg := s.cluster.Config("payments_app")
	oneCfg.MaxConns = 1
	onePool := openPool(t, "payments", oneCfg)
	oneSvc, err := svc.New(onePool)
	check(t, err)
	serve := s.mountLocal(t, oneSvc, s.actor)
	postJSON := func(callCtx context.Context, key string, body svc.StartRequest) *httptest.ResponseRecorder {
		raw, marshalErr := json.Marshal(body)
		check(t, marshalErr)
		req := httptest.NewRequestWithContext(callCtx, http.MethodPost, "/v1/payments", bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", `"`+key+`"`)
		w := httptest.NewRecorder()
		serve(w, req)
		return w
	}

	held, err := onePool.Acquire(ctx)
	check(t, err)
	releaseHeld := sync.OnceFunc(held.Release)
	t.Cleanup(releaseHeld)
	start := time.Now()
	busyResp := postJSON(ctx, uuid.New().String(), svc.StartRequest{
		ReservationID: uuid.New().String(), OrderID: uuid.New().String(), AmountMinor: 1500, Currency: "USD", PaymentToken: "tok_synth_busy",
	})
	busyElapsed := time.Since(start)
	tightCtx, stopTight := context.WithTimeout(ctx, 625*time.Millisecond)
	parentResp := postJSON(tightCtx, uuid.New().String(), svc.StartRequest{
		ReservationID: uuid.New().String(), OrderID: uuid.New().String(), AmountMinor: 1500, Currency: "USD", PaymentToken: "tok_synth_parent",
	})
	stopTight()
	getW := httptest.NewRecorder()
	getStart := time.Now()
	serve(getW, httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/payments/"+uuid.New().String(), http.NoBody))
	getElapsed := time.Since(getStart)
	releaseHeld()
	if busyResp.Code != http.StatusServiceUnavailable || busyElapsed >= 500*time.Millisecond ||
		parentResp.Code != http.StatusGatewayTimeout || getW.Code != http.StatusServiceUnavailable || getElapsed >= 500*time.Millisecond ||
		onePool.Stat().AcquiredConns() != 0 {
		t.Fatalf("busy pool ownership failed: post=%d(%v) parent=%d get=%d(%v) acquired=%d",
			busyResp.Code, busyElapsed, parentResp.Code, getW.Code, getElapsed, onePool.Stat().AcquiredConns())
	}

	okKey := uuid.New().String()
	okReq := svc.StartRequest{
		ReservationID: uuid.New().String(), OrderID: uuid.New().String(), AmountMinor: 1800, Currency: "USD", PaymentToken: "tok_synth_reuse",
	}
	beforeAcq := onePool.Stat().AcquireCount()
	if okResp := postJSON(ctx, okKey, okReq); okResp.Code != http.StatusAccepted || onePool.Stat().AcquireCount()-beforeAcq != 1 {
		t.Fatalf("fresh POST = %d acquires=%d, want 202 and 1", okResp.Code, onePool.Stat().AcquireCount()-beforeAcq)
	}
	beforeReplay := onePool.Stat().AcquireCount()
	if replayResp := postJSON(ctx, okKey, okReq); replayResp.Code != http.StatusAccepted || onePool.Stat().AcquireCount()-beforeReplay != 1 {
		t.Fatalf("replay POST = %d acquires=%d, want 202 and 1", replayResp.Code, onePool.Stat().AcquireCount()-beforeReplay)
	}

	_, err = s.payAdmin.Exec(ctx, `CREATE FUNCTION app.pay_commit_abort_fault() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION 'synthetic commit abort' USING ERRCODE = '40001';
		END; $$;
		CREATE CONSTRAINT TRIGGER pay_commit_abort_trg AFTER INSERT ON app.payments DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
			WHEN (NEW.amount_minor = 40001) EXECUTE FUNCTION app.pay_commit_abort_fault()`)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_, _ = s.payAdmin.Exec(cleanCtx, `DROP TRIGGER IF EXISTS pay_commit_abort_trg ON app.payments; DROP FUNCTION IF EXISTS app.pay_commit_abort_fault()`)
	})
	var jobsBefore int
	check(t, s.payAdmin.QueryRow(ctx, "SELECT count(*) FROM app.river_job WHERE kind = $1", payenqueue.Kind).Scan(&jobsBefore))
	abortKey := uuid.New().String()
	abortReq := svc.StartRequest{
		ReservationID: uuid.New().String(), OrderID: uuid.New().String(), AmountMinor: 40001, Currency: "USD", PaymentToken: "tok_synth_abort",
	}
	if abortResp := postJSON(ctx, abortKey, abortReq); abortResp.Code != http.StatusServiceUnavailable || onePool.Stat().AcquiredConns() != 0 {
		t.Fatalf("commit abort 40001 POST = %d acquired=%d, want 503 and 0", abortResp.Code, onePool.Stat().AcquiredConns())
	}
	var persistedAfterAbort, jobsAfterAbort int
	check(t, s.payAdmin.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM app.payments WHERE reservation_id = $1) + (SELECT count(*) FROM app.request_receipt WHERE idempotency_key = $2),
		(SELECT count(*) FROM app.river_job WHERE kind = $3)`,
		abortReq.ReservationID, abortKey, payenqueue.Kind).Scan(&persistedAfterAbort, &jobsAfterAbort))
	if persistedAfterAbort != 0 || jobsAfterAbort != jobsBefore {
		t.Fatalf("confirmed commit abort persisted state: rows=%d jobs=%d (before %d)", persistedAfterAbort, jobsAfterAbort, jobsBefore)
	}
	_, err = s.payAdmin.Exec(ctx, `DROP TRIGGER pay_commit_abort_trg ON app.payments`)
	check(t, err)
	if retryResp := postJSON(ctx, abortKey, abortReq); retryResp.Code != http.StatusAccepted {
		t.Fatalf("retry after confirmed abort = %d body=%s, want 202", retryResp.Code, retryResp.Body.String())
	}
}

func (s *paymentSuite) testGetPaymentPrincipalIsolation(t *testing.T) {
	ctx := t.Context()
	otherPrincipal := svc.Actor{TenantID: s.actor.TenantID, PrincipalID: uuid.New().String()}
	otherTenant := svc.Actor{TenantID: uuid.New().String(), PrincipalID: s.actor.PrincipalID}
	ownerServe := s.mountLocal(t, s.paySvc, s.actor)
	otherPrincipalServe := s.mountLocal(t, s.paySvc, otherPrincipal)
	otherTenantServe := s.mountLocal(t, s.paySvc, otherTenant)

	resID, orderID := uuid.New().String(), uuid.New().String()
	body, err := json.Marshal(svc.StartRequest{
		ReservationID: resID, OrderID: orderID, AmountMinor: 4200, Currency: "USD", PaymentToken: "tok_synth_ok",
	})
	check(t, err)
	postReq := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/payments", bytes.NewReader(body))
	postReq.Header.Set("Content-Type", "application/json")
	postReq.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
	postRec := httptest.NewRecorder()
	ownerServe(postRec, postReq)
	if postRec.Code != http.StatusAccepted {
		t.Fatalf("owner POST status=%d body=%s, want 202", postRec.Code, postRec.Body.String())
	}
	var accepted svc.AcceptedPayment
	check(t, json.Unmarshal(postRec.Body.Bytes(), &accepted))

	ownerGet := httptest.NewRecorder()
	ownerServe(ownerGet, httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/payments/"+accepted.PaymentID, http.NoBody))
	if ownerGet.Code != http.StatusOK {
		t.Fatalf("owner GET status=%d body=%s, want 200", ownerGet.Code, ownerGet.Body.String())
	}
	var view svc.PaymentView
	check(t, json.Unmarshal(ownerGet.Body.Bytes(), &view))
	if view.PaymentID != accepted.PaymentID || view.ReservationID != resID || view.OrderID != orderID || view.AmountMinor != 4200 {
		t.Fatalf("owner GET view mismatch: %+v", view)
	}

	for _, tc := range []struct {
		name  string
		serve http.HandlerFunc
	}{
		{name: "same_tenant_different_principal", serve: otherPrincipalServe},
		{name: "different_tenant_same_principal", serve: otherTenantServe},
	} {
		rec := httptest.NewRecorder()
		tc.serve(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/payments/"+accepted.PaymentID, http.NoBody))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s GET status=%d body=%s, want 404", tc.name, rec.Code, rec.Body.String())
		}
		if !strings.HasPrefix(rec.Header().Get("Content-Type"), "application/problem+json") {
			t.Fatalf("%s GET content-type=%q, want application/problem+json", tc.name, rec.Header().Get("Content-Type"))
		}
		for _, secret := range []string{accepted.PaymentID, resID, orderID, "4200"} {
			if strings.Contains(rec.Body.String(), secret) {
				t.Fatalf("%s GET leaked %q in body: %s", tc.name, secret, rec.Body.String())
			}
		}
	}
	if _, err := s.paySvc.GetPayment(ctx, otherPrincipal, accepted.PaymentID); !errors.Is(err, svc.ErrNotFound) {
		t.Fatalf("same-tenant different-principal GetPayment got %v, want ErrNotFound", err)
	}
}

func (s *paymentSuite) testConcurrentEqualIdempotencyKeyRaceReplaysSinglePayment(t *testing.T) {
	ctx := t.Context()
	raceLogs := safelogtest.Capture(t)
	raceCfg := s.cluster.Config("payments_app")
	raceCfg.MaxConns = 4
	baseRacePool := openPool(t, "payments", raceCfg)
	barrier := &receiptInsertBarrierTracer{target: 2, release: make(chan struct{})}
	tracedCfg := baseRacePool.Config()
	tracedCfg.ConnConfig.Tracer = barrier
	racePool, err := pgxpool.NewWithConfig(ctx, tracedCfg)
	check(t, err)
	t.Cleanup(racePool.Close)
	raceSvc, err := svc.New(racePool)
	check(t, err)
	serve := s.mountLocal(t, raceSvc, s.actor)

	var jobsBefore int
	check(t, s.payAdmin.QueryRow(ctx, `SELECT count(*) FROM app.river_job WHERE kind=$1`, payenqueue.Kind).Scan(&jobsBefore))

	resID, orderID, idemKey := uuid.New().String(), uuid.New().String(), uuid.New().String()
	payload, err := json.Marshal(svc.StartRequest{
		ReservationID: resID, OrderID: orderID, AmountMinor: 5100, Currency: "USD", PaymentToken: "tok_synth_ok",
	})
	check(t, err)

	type httpResult struct {
		code int
		loc  string
		body []byte
	}
	startGate := make(chan struct{})
	openStart := sync.OnceFunc(func() { close(startGate) })
	results := make(chan httpResult, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			<-startGate
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/payments", bytes.NewReader(payload))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", `"`+idemKey+`"`)
			rec := httptest.NewRecorder()
			serve(rec, req)
			results <- httpResult{code: rec.Code, loc: rec.Header().Get("Location"), body: rec.Body.Bytes()}
		})
	}
	t.Cleanup(func() {
		openStart()
		barrier.Release()
		wg.Wait()
	})
	openStart()
	wg.Wait()
	r1, r2 := <-results, <-results
	if r1.code != http.StatusAccepted || r2.code != http.StatusAccepted {
		t.Fatalf("concurrent equal-key POST statuses = (%d, %d) bodies=(%s, %s), want (202, 202)",
			r1.code, r2.code, r1.body, r2.body)
	}
	var a1, a2 svc.AcceptedPayment
	check(t, json.Unmarshal(r1.body, &a1))
	check(t, json.Unmarshal(r2.body, &a2))
	if a1.PaymentID == "" || a1 != a2 || r1.loc != "/v1/payments/"+a1.PaymentID || r2.loc != r1.loc ||
		a1.ReservationID != resID || a1.OrderID != orderID || a1.Status != "pending" {
		t.Fatalf("concurrent equal-key replay diverged: r1=(%+v, %q) r2=(%+v, %q)", a1, r1.loc, a2, r2.loc)
	}
	if barrier.arrivals.Load() != 2 {
		t.Fatalf("expected both concurrent requests to reach receipt SaveTx, got %d arrivals", barrier.arrivals.Load())
	}
	logText := raceLogs.String()
	if !strings.Contains(logText, string(idempotency.OutcomeCreated)) || !strings.Contains(logText, string(idempotency.OutcomeReplayedRace)) {
		t.Fatalf("expected both created and replayed_race outcomes in logs, got:\n%s", logText)
	}

	var paymentRows, receiptRows, paymentJobs, jobsAfter int
	check(t, s.payAdmin.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM app.payments WHERE tenant_id=$1 AND reservation_id=$2),
		(SELECT count(*) FROM app.request_receipt WHERE tenant_id=$1 AND principal_id=$3 AND idempotency_key=$4),
		(SELECT count(*) FROM app.river_job WHERE args @> jsonb_build_object('payment_id', $5::text)),
		(SELECT count(*) FROM app.river_job WHERE kind=$6)`,
		s.actor.TenantID, resID, s.actor.PrincipalID, idemKey, a1.PaymentID, payenqueue.Kind).Scan(&paymentRows, &receiptRows, &paymentJobs, &jobsAfter))
	if paymentRows != 1 || receiptRows != 1 || paymentJobs != 1 || jobsAfter-jobsBefore != 1 {
		t.Fatalf("concurrent equal-key race left wrong state: payments=%d receipts=%d paymentJobs=%d totalJobDelta=%d",
			paymentRows, receiptRows, paymentJobs, jobsAfter-jobsBefore)
	}

	runWorkerUntil(t, ctx, s.payAdmin, s.workerPool, s.workerClient, 50*time.Millisecond,
		`SELECT status='succeeded' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, a1.PaymentID)
	s.assertCounts(t, resID, 1, 0, 1)
	s.assertFacts(t, resID, 1, 0)
}
