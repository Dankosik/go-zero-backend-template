//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations/jobs/prepare"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/probe"
)

func (s *mailRecoverySuite) testCancelOpenJobsBudgetGuardsReissueGuardsAndSiblingConflict(t *testing.T) {
	ctx := t.Context()
	_, delOpenDispose := s.createInvitation(t, "open-dispose@example.test")
	s.mailSrv.QueueFor(delOpenDispose,
		mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"},
		mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"},
	)
	s.runUntil(t, `SELECT d.status='retryable' AND j.state='retryable' AND j.attempt=2
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, delOpenDispose)

	_, err := mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delOpenDispose, Action: mailrecover.ActionReissue,
		Actor: "ops-inv", Reason: "must refuse reissue before send_by",
		DependentOutcome: "blocked",
		ExpectedStatus:   "retryable", ExpectedAttempt: 2,
		ExpectedJobState: "retryable", ExpectedJobAttempt: 2,
		ReissueSendBy: time.Now().UTC().Add(time.Hour),
	}, s.handler)
	if !errors.Is(err, mailrecover.ErrIneligible) {
		t.Fatalf("reissue before send_by returned %v, want ErrIneligible", err)
	}

	disposedOpen, err := mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delOpenDispose, Action: mailrecover.ActionDispose,
		Actor: "ops-inv", Reason: "cancel open retryable job",
		DependentOutcome: "no send required",
		ExpectedStatus:   "retryable", ExpectedAttempt: 2,
		ExpectedJobState: "retryable", ExpectedJobAttempt: 2,
	}, s.handler)
	check(t, err)
	if disposedOpen.Status != "cancelled" || disposedOpen.JobState != "cancelled" {
		t.Fatalf("dispose did not cancel open River job: %+v", disposedOpen)
	}

	_, delOpenConfirm := s.createInvitation(t, "open-confirm@example.test")
	s.mailSrv.QueueFor(delOpenConfirm,
		mailtest.Action{DropAfterAccept: true},
		mailtest.Action{Status: 503, ErrorName: "internal_server_error"},
	)
	s.runUntil(t, `SELECT d.status='uncertain' AND j.state='retryable' AND j.attempt=2
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, delOpenConfirm)
	storedOpen, ok := s.mailSrv.ByKey(delOpenConfirm)
	if !ok {
		t.Fatal("missing storedOpen")
	}
	confirmedOpen, err := mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delOpenConfirm, Action: mailrecover.ActionConfirmAccepted,
		Actor: "ops-inv", Reason: "confirm while River job still retryable",
		ExpectedStatus: "uncertain", ExpectedAttempt: 2,
		ExpectedJobState: "retryable", ExpectedJobAttempt: 2,
		ProviderName: "resend", ProviderMessageID: storedOpen.ID, RequireProviderCheck: true,
	}, s.handler)
	check(t, err)
	if confirmedOpen.Status != "accepted" || confirmedOpen.JobState != "cancelled" {
		t.Fatalf("confirm_accepted did not cancel open River job: %+v", confirmedOpen)
	}

	_, delBudget := s.createInvitation(t, "budget-cap@example.test")
	_, err = s.admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", delBudget)
	check(t, err)
	s.mailSrv.QueueFor(delBudget,
		mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"},
		mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"},
	)
	s.runUntil(t, `SELECT d.status='retryable' AND j.state='discarded'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, delBudget)
	_, err = mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delBudget, Action: mailrecover.ActionRetry,
		Actor: "ops-inv", Reason: "first budget slot",
		ExpectedStatus: "retryable", ExpectedAttempt: 1,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
	}, s.handler)
	check(t, err)
	s.runUntil(t, `SELECT d.status='retryable' AND j.state='discarded' AND j.attempt=2
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, delBudget)
	for _, stale := range []mailrecover.Approval{
		{
			ID: uuid.New().String(), DeliveryID: delBudget, Action: mailrecover.ActionRetry,
			Actor: "ops-inv", Reason: "stale expected status",
			ExpectedStatus: "pending", ExpectedAttempt: 2,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 2,
		},
		{
			ID: uuid.New().String(), DeliveryID: delBudget, Action: mailrecover.ActionRetry,
			Actor: "ops-inv", Reason: "stale expected job attempt",
			ExpectedStatus: "retryable", ExpectedAttempt: 2,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 2,
		},
	} {
		if _, err := mailrecover.Run(ctx, s.workerPool, stale, s.handler); !errors.Is(err, mailrecover.ErrIneligible) {
			t.Fatalf("stale snapshot %q returned %v, want ErrIneligible", stale.Reason, err)
		}
	}
	var budgetDecisions int
	check(t, s.admin.QueryRow(ctx, "SELECT count(*) FROM app.mail_delivery_recovery WHERE delivery_id=$1", delBudget).Scan(&budgetDecisions))
	if budgetDecisions != 1 {
		t.Fatalf("stale snapshot mutated recovery decisions: got %d, want 1", budgetDecisions)
	}

	_, err = mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delBudget, Action: mailrecover.ActionRetry,
		Actor: "ops-inv", Reason: "budget exhausted",
		ExpectedStatus: "retryable", ExpectedAttempt: 2,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 1,
	}, s.handler)
	if !errors.Is(err, mailrecover.ErrIneligible) {
		t.Fatalf("retry beyond budget returned %v, want ErrIneligible", err)
	}

	_, delExpiredRetry := s.createInvitation(t, "expired-retry@example.test")
	_, err = s.admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", delExpiredRetry)
	check(t, err)
	s.mailSrv.QueueFor(delExpiredRetry, mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"})
	s.runUntil(t, `SELECT d.status='retryable' AND j.state='discarded'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, delExpiredRetry)
	_, err = s.admin.Exec(ctx, "UPDATE app.mail_deliveries SET send_by=clock_timestamp() - interval '1 minute' WHERE delivery_id=$1", delExpiredRetry)
	check(t, err)
	_, err = mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delExpiredRetry, Action: mailrecover.ActionRetry,
		Actor: "ops-inv", Reason: "must refuse retry after send_by",
		ExpectedStatus: "retryable", ExpectedAttempt: 1,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
	}, s.handler)
	if !errors.Is(err, mailrecover.ErrIneligible) {
		t.Fatalf("retry after send_by returned %v, want ErrIneligible", err)
	}

	_, err = s.admin.Exec(ctx, `INSERT INTO app.river_job (kind, queue, args, max_attempts)
		VALUES ('mail_send_v1', 'mail', jsonb_build_object('delivery_id', $1::text), 1)`, delBudget)
	check(t, err)
	_, err = mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delBudget, Action: mailrecover.ActionRetry,
		Actor: "ops-inv", Reason: "sibling job active",
		ExpectedStatus: "retryable", ExpectedAttempt: 2,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 2,
	}, s.handler)
	if !errors.Is(err, mailrecover.ErrConflict) {
		t.Fatalf("retry with sibling available job returned %v, want ErrConflict", err)
	}
	_, err = s.admin.Exec(ctx, `UPDATE app.river_job SET state='cancelled', finalized_at=clock_timestamp()
		WHERE args @> jsonb_build_object('delivery_id', $1::text) AND state='available'`, delBudget)
	check(t, err)

	_, delReissueGuard := s.createInvitation(t, "reissue-guards@example.test")
	s.mailSrv.QueueFor(delReissueGuard, mailtest.Action{Status: 422, ErrorName: "validation_error"})
	s.runUntil(t, `SELECT status='failed_permanent' FROM app.mail_deliveries WHERE delivery_id=$1`, delReissueGuard)
	_, err = mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delReissueGuard, Action: mailrecover.ActionReissue,
		Actor: "ops-inv", Reason: "past send_by rejected",
		DependentOutcome: "blocked",
		ExpectedStatus:   "failed_permanent", ExpectedAttempt: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 1,
		ReissueSendBy: time.Now().UTC().Add(-time.Minute),
	}, s.handler)
	if !errors.Is(err, mailrecover.ErrIneligible) {
		t.Fatalf("reissue with past send_by returned %v, want ErrIneligible", err)
	}
	_, err = s.admin.Exec(ctx, "UPDATE app.mail_deliveries SET template_version=2 WHERE delivery_id=$1", delReissueGuard)
	check(t, err)
	_, err = mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delReissueGuard, Action: mailrecover.ActionReissue,
		Actor: "ops-inv", Reason: "template downgrade rejected",
		DependentOutcome: "blocked",
		ExpectedStatus:   "failed_permanent", ExpectedAttempt: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 1,
		ReissueTemplateVer: 1,
		ReissueSendBy:      time.Now().UTC().Add(time.Hour),
	}, s.handler)
	if !errors.Is(err, mailrecover.ErrIneligible) {
		t.Fatalf("reissue template downgrade returned %v, want ErrIneligible", err)
	}

	_, delOverAttempt := s.createInvitation(t, "over-attempt-retry@example.test")
	_, err = s.admin.Exec(ctx, "UPDATE app.mail_deliveries SET status='retryable', attempt_count=2 WHERE delivery_id=$1", delOverAttempt)
	check(t, err)
	_, err = s.admin.Exec(ctx, `UPDATE app.river_job SET state='discarded', attempt=2, max_attempts=1, finalized_at=now()
		WHERE args @> jsonb_build_object('delivery_id', $1::text)`, delOverAttempt)
	check(t, err)
	if _, err := mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delOverAttempt, Action: mailrecover.ActionRetry,
		Actor: "ops-inv", Reason: "attempt exceeds max_attempts",
		ExpectedStatus: "retryable", ExpectedAttempt: 2,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 1,
	}, s.handler); !errors.Is(err, mailrecover.ErrIneligible) {
		t.Fatalf("retry with attempt > max_attempts returned %v, want ErrIneligible", err)
	}
	expect(t, s.admin, `SELECT state='discarded' AND attempt=2 AND max_attempts=1 AND finalized_at IS NOT NULL
		FROM app.river_job WHERE args @> jsonb_build_object('delivery_id', $1::text)`, delOverAttempt)

	_, delMissingJob := s.createInvitation(t, "missing-job-retry@example.test")
	_, err = s.admin.Exec(ctx, "UPDATE app.mail_deliveries SET status='retryable', attempt_count=1 WHERE delivery_id=$1", delMissingJob)
	check(t, err)
	_, err = s.admin.Exec(ctx, "DELETE FROM app.river_job WHERE args @> jsonb_build_object('delivery_id', $1::text)", delMissingJob)
	check(t, err)
	callsBeforeMissing := s.mailSrv.Calls()
	if _, err := mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delMissingJob, Action: mailrecover.ActionRetry,
		Actor: "ops-inv", Reason: "river job missing",
		ExpectedStatus: "retryable", ExpectedAttempt: 1,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
	}, s.handler); !errors.Is(err, mailrecover.ErrIneligible) {
		t.Fatalf("retry with missing river job returned %v, want ErrIneligible", err)
	}
	expect(t, s.admin, `SELECT count(*)=0 FROM app.mail_delivery_recovery WHERE delivery_id=$1`, delMissingJob)
	if s.mailSrv.Calls() != callsBeforeMissing {
		t.Fatalf("missing river job retry contacted provider %d times", s.mailSrv.Calls()-callsBeforeMissing)
	}
}

func (s *mailRecoverySuite) testOfflineIdempotentReplayAndDecisionIDConflictForReissueAndConfirm(t *testing.T) {
	ctx := t.Context()
	_, delReplay, storedReplay := s.escalatePastWindow(t, "offline-replay@example.test")

	reissueSendBy := time.Now().UTC().Add(2 * time.Hour).Truncate(time.Microsecond)
	reissueApp := mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delReplay, Action: mailrecover.ActionReissue,
		Actor: "ops-inv", Reason: "reissue replay check",
		DependentOutcome: "owner accepted duplicate risk",
		RiskAcknowledged: true,
		ExpectedStatus:   "needs_reconciliation", ExpectedAttempt: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ReissueSendBy: reissueSendBy,
	}
	firstReissue, err := mailrecover.Run(ctx, s.workerPool, reissueApp, s.handler)
	check(t, err)
	reissueRep, err := mailrecover.Run(ctx, s.workerPool, reissueApp, s.handler)
	check(t, err)
	if !reissueRep.AlreadyApplied || reissueRep.ReplacementDeliveryID != firstReissue.ReplacementDeliveryID || reissueRep.ReplacementDeliveryID == "" {
		t.Fatalf("reissue replay failed: first=%+v replay=%+v", firstReissue, reissueRep)
	}

	diffSendBy := reissueApp
	diffSendBy.ReissueSendBy = reissueSendBy.Add(time.Hour)
	if _, err := mailrecover.Run(ctx, s.workerPool, diffSendBy, s.handler); !errors.Is(err, mailrecover.ErrConflict) {
		t.Fatalf("reissue replay with different send_by returned %v, want ErrConflict", err)
	}
	diffDel := reissueApp
	diffDel.DeliveryID = uuid.New().String()
	if _, err := mailrecover.Run(ctx, s.workerPool, diffDel, s.handler); !errors.Is(err, mailrecover.ErrConflict) {
		t.Fatalf("reused decision_id with nonexistent delivery returned %v, want ErrConflict", err)
	}

	confirmApp := mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delReplay, Action: mailrecover.ActionConfirmAccepted,
		Actor: "ops-inv", Reason: "late confirm replay check",
		EvidenceRef:    "ticket-999",
		ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ProviderName: "resend", ProviderMessageID: storedReplay.ID, RequireProviderCheck: true,
	}
	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()
	noVerifyHandler := s.handler
	noVerifyHandler.Verify = func(context.Context, string, string) (mailrecover.VerifiedMessage, error) {
		t.Fatal("Verify must not be called when DB precheck fails or ctx is canceled")
		return mailrecover.VerifiedMessage{}, nil
	}
	if _, err := mailrecover.Run(canceledCtx, s.workerPool, confirmApp, noVerifyHandler); !errors.Is(err, mailrecover.ErrUnavailable) {
		t.Fatalf("canceled ctx before Verify returned %v, want ErrUnavailable", err)
	}

	_, err = mailrecover.Run(ctx, s.workerPool, confirmApp, s.handler)
	check(t, err)

	offlineHandler := s.handler
	offlineHandler.Verify = func(context.Context, string, string) (mailrecover.VerifiedMessage, error) {
		t.Fatal("Verify must not be called when replaying an already committed decision_id")
		return mailrecover.VerifiedMessage{}, nil
	}
	confirmRep, err := mailrecover.Run(ctx, s.workerPool, confirmApp, offlineHandler)
	check(t, err)
	if !confirmRep.AlreadyApplied || !confirmRep.DuplicateRisk || confirmRep.Status != "accepted" {
		t.Fatalf("offline confirm_accepted replay failed: %+v", confirmRep)
	}

	wrongMsgID := confirmApp
	wrongMsgID.ProviderMessageID = "bogus-msg-id"
	if _, err := mailrecover.Run(ctx, s.workerPool, wrongMsgID, offlineHandler); !errors.Is(err, mailrecover.ErrConflict) {
		t.Fatalf("reused confirm decision_id with different msg id returned %v, want ErrConflict", err)
	}
	flippedMode := confirmApp
	flippedMode.RequireProviderCheck = false
	if _, err := mailrecover.Run(ctx, s.workerPool, flippedMode, offlineHandler); !errors.Is(err, mailrecover.ErrConflict) {
		t.Fatalf("reused confirm decision_id with flipped verification mode returned %v, want ErrConflict", err)
	}
	s.runUntil(t, `SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1`, reissueRep.ReplacementDeliveryID)
}

func (s *mailRecoverySuite) testDecisionHistoryDistinctFieldsAndTemplateVersions(t *testing.T) {
	ctx := t.Context()
	_, delID := s.createInvitation(t, "history-fields@example.test")
	emptyRep, err := mailrecover.Inspect(ctx, s.workerPool, delID, s.handler)
	check(t, err)
	if emptyRep.Decisions != nil || emptyRep.OperatorRetries != 0 || emptyRep.ReplacementDeliveryID != "" {
		t.Fatalf("expected empty decision history, got %+v", emptyRep)
	}

	_, err = s.admin.Exec(ctx, "UPDATE app.mail_deliveries SET status='retryable', attempt_count=0 WHERE delivery_id=$1", delID)
	check(t, err)
	_, err = s.admin.Exec(ctx, "UPDATE app.river_job SET state='discarded', attempt=10, finalized_at=now() WHERE args @> jsonb_build_object('delivery_id', $1::text)", delID)
	check(t, err)

	retryApp := mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delID, Action: mailrecover.ActionRetry,
		Actor: "ops-alpha", Reason: "contact restored after bounce",
		ExpectedStatus: "retryable", ExpectedAttempt: 0,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 10, Budget: 1,
	}
	retryRep, err := mailrecover.Run(ctx, s.workerPool, retryApp, s.handler)
	check(t, err)
	if retryRep.OperatorRetries != 1 || len(retryRep.Decisions) != 1 ||
		retryRep.Decisions[0].DecisionID != retryApp.ID ||
		retryRep.Decisions[0].Actor != retryApp.Actor ||
		retryRep.Decisions[0].Reason != retryApp.Reason ||
		retryRep.Decisions[0].ReplacementDeliveryID != "" {
		t.Fatalf("unexpected first decision report: %+v", retryRep)
	}

	s.mailSrv.QueueFor(delID, mailtest.Action{Status: 422, ErrorName: "validation_error"})
	s.runUntil(t, `SELECT status='failed_permanent' AND attempt_count=1 FROM app.mail_deliveries WHERE delivery_id=$1`, delID)

	v2Handler := s.handler
	v2Handler.Prepare = func(pctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
		if d.TemplateVersion == 2 {
			d.TemplateVersion = 1
		}
		return prepare.Prepare(pctx, tx, d)
	}
	reissueApp := mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delID, Action: mailrecover.ActionReissue,
		Actor: "ops-beta", Reason: "upgrade template version on reissue",
		DependentOutcome: "single replacement email authorized",
		ExpectedStatus:   "failed_permanent", ExpectedAttempt: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 11,
		ReissueTemplateVer: 2,
		ReissueSendBy:      time.Now().UTC().Add(2 * time.Hour).Truncate(time.Microsecond),
	}
	reissueRep, err := mailrecover.Run(ctx, s.workerPool, reissueApp, v2Handler)
	check(t, err)
	if reissueRep.ReplacementDeliveryID == "" || reissueRep.OperatorRetries != 1 || len(reissueRep.Decisions) != 2 {
		t.Fatalf("unexpected upgraded reissue report: %+v", reissueRep)
	}
	var origVer, replVer int64
	check(t, s.admin.QueryRow(ctx, "SELECT template_version FROM app.mail_deliveries WHERE delivery_id=$1", delID).Scan(&origVer))
	check(t, s.admin.QueryRow(ctx, "SELECT template_version FROM app.mail_deliveries WHERE delivery_id=$1", reissueRep.ReplacementDeliveryID).Scan(&replVer))
	if origVer != 1 || replVer != 2 {
		t.Fatalf("template versions orig=%d repl=%d, want 1 and 2", origVer, replVer)
	}

	inspected, err := mailrecover.Inspect(ctx, s.workerPool, delID, v2Handler)
	check(t, err)
	if len(inspected.Decisions) != 2 || inspected.OperatorRetries != 1 || inspected.ReplacementDeliveryID != reissueRep.ReplacementDeliveryID {
		t.Fatalf("unexpected multi-decision inspect report: %+v", inspected)
	}
	if inspected.Decisions[0].DecisionID != retryApp.ID || inspected.Decisions[0].Actor != "ops-alpha" || inspected.Decisions[0].Reason != "contact restored after bounce" ||
		inspected.Decisions[1].DecisionID != reissueApp.ID || inspected.Decisions[1].Actor != "ops-beta" || inspected.Decisions[1].Reason != "upgrade template version on reissue" ||
		inspected.Decisions[1].ReplacementDeliveryID != reissueRep.ReplacementDeliveryID {
		t.Fatalf("decision history fields or order mismatch: %+v", inspected.Decisions)
	}

	reissueReplay, err := mailrecover.Run(ctx, s.workerPool, reissueApp, v2Handler)
	check(t, err)
	if !reissueReplay.AlreadyApplied || reissueReplay.ReplacementDeliveryID != reissueRep.ReplacementDeliveryID || len(reissueReplay.Decisions) != 2 {
		t.Fatalf("unexpected upgraded reissue replay report: %+v", reissueReplay)
	}

	defaultVerReplay := reissueApp
	defaultVerReplay.ReissueTemplateVer = 0
	if _, err := mailrecover.Run(ctx, s.workerPool, defaultVerReplay, v2Handler); !errors.Is(err, mailrecover.ErrConflict) {
		t.Fatalf("reissue replay with default template version returned %v, want ErrConflict", err)
	}
}

func (s *mailRecoverySuite) testProviderErrorRedactionInterruptAndRemoteOnlyInspect(t *testing.T) {
	ctx := t.Context()
	const providerMarker = "private-mail-provider-response-marker"
	invID, delID, stored := s.escalatePastWindow(t, "provider-marker@example.test")

	remoteCalls := 0
	remoteInspected, err := mailrecover.Inspect(ctx, s.workerPool, delID, mailrecover.Handler{
		PrepareRemote: func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
			remoteCalls++
			return mailworker.Prepared{}, errors.New("should not invoke PrepareRemote during Inspect")
		},
		Transport: s.workerClient,
	})
	check(t, err)
	if remoteCalls != 0 || remoteInspected.Status != "needs_reconciliation" || remoteInspected.Eligible != nil {
		t.Fatalf("remote-only Inspect called PrepareRemote=%d or returned unexpected report: %+v", remoteCalls, remoteInspected)
	}

	workDir := t.TempDir()
	failURL, failCAPath, failKeyPath := startTLSStub(t, "op-secret-"+providerMarker, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"name":"application_error","message":"` + providerMarker + `"}`))
	}))

	approvalPath := writeJSONFile(t, workDir, "approval.json", mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delID, Action: mailrecover.ActionConfirmAccepted,
		Actor: "ops-inv", Reason: "verify against failing provider",
		ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ProviderName: "resend", ProviderMessageID: stored.ID, RequireProviderCheck: true,
	})
	badProvCfgPath := writeJSONFile(t, workDir, "bad-provider.json", map[string]any{
		"Postgres":     s.workerCfg,
		"Operator":     "ops-inv",
		"ApprovalFile": approvalPath,
		"OperatorMail": map[string]any{
			"BaseURL":    failURL,
			"AccountID":  s.mailSrv.AccountID,
			"APIKeyFile": failKeyPath,
			"CAFile":     failCAPath,
			"From":       "Invitations <no-reply@example.test>",
		},
	})

	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, s.recoverBin, "-f", badProvCfgPath)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	runErr := cmd.Run()
	exitErr, ok := errors.AsType[*exec.ExitError](runErr)
	if !ok || exitErr.ExitCode() != 1 || stdout.Len() != 0 ||
		strings.TrimSpace(stderr.String()) != mailrecover.ErrUnavailable.Error() ||
		strings.Contains(stderr.String(), providerMarker) {
		t.Fatalf("failing provider binary: err=%v stdout=%q stderr=%q", runErr, stdout.String(), stderr.String())
	}

	blockStarted := make(chan struct{})
	signalStarted := sync.OnceFunc(func() { close(blockStarted) })
	blockRelease := make(chan struct{})
	releaseBlock := sync.OnceFunc(func() { close(blockRelease) })
	blockURL, blockCAPath, _ := startTLSStub(t, "unused", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		signalStarted()
		select {
		case <-blockRelease:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	blockCfgPath := writeJSONFile(t, workDir, "block-provider.json", map[string]any{
		"Postgres":     s.workerCfg,
		"Operator":     "ops-inv",
		"ApprovalFile": approvalPath,
		"OperatorMail": map[string]any{
			"BaseURL":    blockURL,
			"AccountID":  s.mailSrv.AccountID,
			"APIKeyFile": failKeyPath,
			"CAFile":     blockCAPath,
			"From":       "Invitations <no-reply@example.test>",
		},
	})

	intProc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 6 * time.Second}, s.recoverBin, "-f", blockCfgPath)
	defer releaseBlock()
	startWaitCtx, startWaitCancel := context.WithTimeout(ctx, 5*time.Second)
	select {
	case <-blockStarted:
	case <-intProc.Done():
		startWaitCancel()
		t.Fatalf("mail-recover exited before blocking provider: %v stderr=%q", intProc.Wait(), intProc.Stderr())
	case <-startWaitCtx.Done():
		startWaitCancel()
		t.Fatalf("mail-recover did not reach blocking provider; stderr=%q", intProc.Stderr())
	}
	startWaitCancel()

	check(t, intProc.Signal(syscall.SIGTERM))
	waitCtx, waitCancel := context.WithTimeout(ctx, 6*time.Second)
	defer waitCancel()
	intErr := intProc.WaitContext(waitCtx)
	code, exited := intProc.ExitCode()
	if intErr == nil || !exited || code != 1 || intProc.Stdout() != "" ||
		strings.TrimSpace(intProc.Stderr()) != mailrecover.ErrUnavailable.Error() ||
		strings.Contains(intProc.Stderr(), "Got signal") || strings.Contains(intProc.Stderr(), "shutting down...") {
		t.Fatalf("interrupted mail-recover: err=%v exited=%t code=%d stdout=%q stderr=%q", intErr, exited, code, intProc.Stdout(), intProc.Stderr())
	}
	releaseBlock()
	expect(t, s.admin, `SELECT count(*)=0 FROM app.mail_delivery_recovery WHERE delivery_id=$1`, delID)

	t.Run("interruptDuringInspection", func(t *testing.T) {
		subCtx := t.Context()
		subDir := t.TempDir()
		inspectApprovalPath := writeJSONFile(t, subDir, "approval.json", mailrecover.Approval{
			ID: uuid.New().String(), DeliveryID: delID, Action: mailrecover.ActionInspect,
			Actor: "ops-inv", Reason: "check delivery while locked",
		})
		inspectCfgPath := writeJSONFile(t, subDir, "inspect.json", map[string]any{
			"Postgres":     s.workerCfg,
			"Operator":     "ops-inv",
			"ApprovalFile": inspectApprovalPath,
			"OperatorMail": s.mailSrv.OperatorConfig("Invitations <no-reply@example.test>"),
		})

		holder, err := s.admin.Begin(subCtx)
		check(t, err)
		rollbackHolder := sync.OnceFunc(func() {
			cleanCtx, cleanCancel := cleanupCtx(t)
			defer cleanCancel()
			_ = postgres.Rollback(cleanCtx, holder)
		})
		defer rollbackHolder()
		_, err = holder.Exec(subCtx, "SELECT id FROM app.invitations WHERE id=$1 FOR UPDATE", invID)
		check(t, err)

		report, err := mailrecover.Inspect(subCtx, s.workerPool, delID, s.handler)
		check(t, err)
		if report.Status != "needs_reconciliation" || report.EligibilityReason != "mail_unavailable" {
			t.Fatalf("source lock timeout: status=%q reason=%q", report.Status, report.EligibilityReason)
		}

		inspectProc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 6 * time.Second}, s.recoverBin, "-f", inspectCfgPath)
		defer rollbackHolder()

		awaitSQLOrDone(t, subCtx, s.admin, inspectProc.Done(), inspectProc.Wait, 5*time.Second, time.Millisecond,
			`SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))`)
		check(t, inspectProc.Signal(syscall.SIGTERM))
		inspectWaitCtx, inspectWaitCancel := context.WithTimeout(subCtx, 6*time.Second)
		defer inspectWaitCancel()
		inspectErr := inspectProc.WaitContext(inspectWaitCtx)
		inspectCode, inspectExited := inspectProc.ExitCode()
		if inspectErr == nil || !inspectExited || inspectCode != 1 || inspectProc.Stdout() != "" ||
			strings.TrimSpace(inspectProc.Stderr()) != mailrecover.ErrUnavailable.Error() {
			t.Fatalf("interrupted inspect: err=%v exited=%t code=%d stdout=%q stderr=%q",
				inspectErr, inspectExited, inspectCode, inspectProc.Stdout(), inspectProc.Stderr())
		}
	})
}

func (s *mailRecoverySuite) testRemoteSourceDriftConflictVsUnavailable(t *testing.T) {
	ctx := t.Context()
	const recipient = "remote-drift@example.test"
	_, delID := s.createInvitation(t, recipient)
	_, err := s.admin.Exec(ctx, "UPDATE app.mail_deliveries SET status='retryable', attempt_count=0 WHERE delivery_id=$1", delID)
	check(t, err)
	_, err = s.admin.Exec(ctx, "UPDATE app.river_job SET state='discarded', attempt=1, max_attempts=1, finalized_at=now() WHERE args @> jsonb_build_object('delivery_id', $1::text)", delID)
	check(t, err)

	retryApp := mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delID, Action: mailrecover.ActionRetry,
		Actor: "ops-inv", Reason: "retry after remote source recovery",
		ExpectedStatus: "retryable", ExpectedAttempt: 0,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
	}

	driftHandler := mailrecover.Handler{
		PrepareRemote: func(rctx context.Context, d mailworker.Delivery) (mailworker.Prepared, error) {
			if _, execErr := s.admin.Exec(rctx, "UPDATE app.mail_deliveries SET send_by = send_by + interval '5 minutes' WHERE delivery_id=$1", delID); execErr != nil {
				return mailworker.Prepared{}, execErr
			}
			return prepare.Render(d, recipient)
		},
	}
	if _, err := mailrecover.Run(ctx, s.workerPool, retryApp, driftHandler); !errors.Is(err, mailrecover.ErrConflict) {
		t.Fatalf("delivery drift after remote prepare got %v, want ErrConflict", err)
	}

	outageApp := retryApp
	outageApp.ID = uuid.New().String()
	outageHandler := mailrecover.Handler{
		PrepareRemote: func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
			return mailworker.Prepared{}, errors.New("remote source rpc unavailable")
		},
	}
	if _, err := mailrecover.Run(ctx, s.workerPool, outageApp, outageHandler); !errors.Is(err, mailrecover.ErrUnavailable) {
		t.Fatalf("remote prepare outage got %v, want ErrUnavailable", err)
	}

	var decisionCount int
	var jobState string
	check(t, s.admin.QueryRow(ctx, "SELECT count(*) FROM app.mail_delivery_recovery WHERE delivery_id=$1", delID).Scan(&decisionCount))
	check(t, s.admin.QueryRow(ctx, "SELECT state::text FROM app.river_job WHERE args @> jsonb_build_object('delivery_id', $1::text)", delID).Scan(&jobState))
	if decisionCount != 0 || jobState != "discarded" {
		t.Fatalf("failed remote recovery mutated state: decisions=%d jobState=%q", decisionCount, jobState)
	}
}

func (s *mailRecoverySuite) testOperatorAssertedConfirmAccepted(t *testing.T) {
	ctx := t.Context()
	_, delID, _ := s.escalatePastWindow(t, "operator-asserted@example.test")

	retrievesBefore := s.mailSrv.RetrieveCalls()
	assertedHandler := s.handler
	assertedHandler.Verify = nil

	approval := mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delID, Action: mailrecover.ActionConfirmAccepted,
		Actor: "ops-inv", Reason: "confirmed via external smtp receipt",
		EvidenceRef:    "smtp-receipt-4242",
		ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ProviderName: "postbox", ProviderMessageID: "pb-msg-4242",
		RequireProviderCheck: false,
	}
	rep, err := mailrecover.Run(ctx, s.workerPool, approval, assertedHandler)
	check(t, err)
	if rep.AlreadyApplied || rep.Status != "accepted" || !rep.Closed || rep.UncertainSince == nil ||
		rep.ProviderName != "postbox" || rep.ProviderMessageID != "pb-msg-4242" ||
		len(rep.Decisions) != 1 || rep.Decisions[0].VerificationMode != mailrecover.VerificationOperatorAsserted ||
		rep.Decisions[0].EvidenceRef != "smtp-receipt-4242" {
		t.Fatalf("unexpected operator_asserted confirm_accepted report: %+v", rep)
	}
	if s.mailSrv.RetrieveCalls() != retrievesBefore {
		t.Fatalf("operator_asserted confirmation contacted provider retrieve %d times", s.mailSrv.RetrieveCalls()-retrievesBefore)
	}
	expect(t, s.admin, `SELECT d.status='accepted' AND d.provider_name='postbox'
		AND d.provider_message_id='pb-msg-4242' AND d.accepted_at IS NOT NULL
		AND d.last_error_code IS NULL AND d.active_attempt_id IS NULL
		AND r.verification_mode='operator_asserted' AND r.evidence_ref='smtp-receipt-4242'
		FROM app.mail_deliveries d
		JOIN app.mail_delivery_recovery r ON r.delivery_id=d.delivery_id
		WHERE d.delivery_id=$1`, delID)

	replayed, err := mailrecover.Run(ctx, s.workerPool, approval, assertedHandler)
	check(t, err)
	if !replayed.AlreadyApplied || replayed.Status != "accepted" || replayed.ProviderMessageID != "pb-msg-4242" {
		t.Fatalf("operator_asserted replay failed: %+v", replayed)
	}
	flipped := approval
	flipped.RequireProviderCheck = true
	if _, err := mailrecover.Run(ctx, s.workerPool, flipped, s.handler); !errors.Is(err, mailrecover.ErrConflict) {
		t.Fatalf("reused operator_asserted decision with RequireProviderCheck=true returned %v, want ErrConflict", err)
	}
}
