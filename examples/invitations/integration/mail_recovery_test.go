//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/examples/invitations/jobs/producer"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/recover/resendcmd"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/pgtest"
)

type mailRecoverySuite struct {
	cluster      *pgtest.Cluster
	admin        *pgx.Conn
	appPool      *pgxpool.Pool
	workerCfg    postgres.Config
	workerPool   *pgxpool.Pool
	enqueue      func(context.Context, pgx.Tx, string) error
	mailSrv      *mailtest.Server
	workerClient *resend.Client
	opClient     *resend.Client
	mailWorker   resendworker.Local
	handler      mailrecover.Handler
	recoverBin   string
}

func newMailRecoverySuite(t *testing.T) *mailRecoverySuite {
	t.Helper()
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../jobs")

	admin := connectConn(t, cluster.AdminDSN("invitations"))
	appPool := openPool(t, "invitations", cluster.Config("invitations_app"))
	workerCfg := cluster.Config("invitations_worker")
	workerPool := openWorkerPool(t, "invitations", workerCfg)

	enqueue, err := producer.New()
	check(t, err)
	mailSrv := mailtest.Start(t)
	workerClient := newResendClient(t, mailSrv.Config("Invitations <no-reply@example.test>"))
	opClient := newResendClient(t, mailSrv.OperatorConfig("Invitations <no-reply@example.test>"))
	recoverBin := buildBinary(t, t.TempDir(), "mail-recover", "../jobs/cmd/mail-recover")

	return &mailRecoverySuite{
		cluster:      cluster,
		admin:        admin,
		appPool:      appPool,
		workerCfg:    workerCfg,
		workerPool:   workerPool,
		enqueue:      enqueue,
		mailSrv:      mailSrv,
		workerClient: workerClient,
		opClient:     opClient,
		mailWorker: resendworker.Local{
			CheckAccess: prepare.CheckSourceAccess,
			PrepareTx:   prepare.Prepare,
		},
		handler: mailrecover.Handler{
			Prepare:            prepare.Prepare,
			Transport:          workerClient,
			Verify:             resendcmd.NewVerifier(opClient),
			CheckAccess:        prepare.CheckSourceAccess,
			DispatchSettleWait: 10 * time.Millisecond,
		},
		recoverBin: recoverBin,
	}
}

func (s *mailRecoverySuite) createInvitation(t *testing.T, recipient string) (string, string) {
	t.Helper()
	invID := uuid.New().String()
	return invID, createInvitationWithMail(t, t.Context(), s.appPool, s.admin, s.enqueue, invID, recipient)
}

func (s *mailRecoverySuite) runUntil(t *testing.T, cond string, args ...any) {
	t.Helper()
	done, errFn, stopRun := startBackground(t, t.Context(), func(runCtx context.Context) error {
		return s.mailWorker.Run(runCtx, s.workerPool, s.workerClient, 2, 2*time.Second)
	})
	awaitSQLOrDone(t, t.Context(), s.admin, done, errFn, 15*time.Second, 15*time.Millisecond, cond, args...)
	check(t, stopRun())
}

func (s *mailRecoverySuite) escalatePastWindow(t *testing.T, recipient string) (invID, delID string, stored *mailtest.StoredEmail) {
	t.Helper()
	ctx := t.Context()
	invID, delID = s.createInvitation(t, recipient)
	s.mailSrv.QueueFor(delID, mailtest.Action{DropAfterAccept: true})
	s.runUntil(t, `SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$1`, delID)
	var ok bool
	stored, ok = s.mailSrv.ByKey(delID)
	if !ok {
		t.Fatalf("provider did not accept %s before drop", delID)
	}
	_, err := s.admin.Exec(ctx, "UPDATE app.mail_deliveries SET uncertain_since=now()-interval '23 hours' WHERE delivery_id=$1", delID)
	check(t, err)
	_, err = s.admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('delivery_id', $1::text)", delID)
	check(t, err)
	s.runUntil(t, `SELECT d.status='needs_reconciliation' AND j.state='cancelled'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, delID)
	return invID, delID, stored
}

func TestInvitationMailRecovery(t *testing.T) {
	s := newMailRecoverySuite(t)
	t.Run("inspectDuringCompletion", s.testInspectDuringCompletion)
	t.Run("inspectStoredFailureReasons", s.testInspectStoredFailureReasons)
	t.Run("remoteReissueCommittedDuringLookup", s.testRemoteReissueCommittedDuringLookup)
	t.Run("previouslyAcceptedPastWindowVerifiedAndConfirmedViaBinary", s.testPreviouslyAcceptedPastWindowVerifiedAndConfirmedViaBinary)
	t.Run("previouslyAcceptedWithinWindowExhaustedIdempotentRetry", s.testPreviouslyAcceptedWithinWindowExhaustedIdempotentRetry)
	t.Run("dispatchingDiscardedWithNullUncertainSinceFencesZombie", s.testDispatchingDiscardedWithNullUncertainSinceFencesZombie)
	t.Run("procedureFailureBeforeAndAtCommit", s.testProcedureFailureBeforeAndAtCommit)
	t.Run("concurrentOperatorsRunningWorkerAndLateConfirmation", s.testConcurrentOperatorsRunningWorkerAndLateConfirmation)
	t.Run("dispatchingIdempotentRetryFencesZombieAndSettles", s.testDispatchingIdempotentRetryFencesZombieAndSettles)
	t.Run("cancelOpenJobsBudgetGuardsReissueGuardsAndSiblingConflict", s.testCancelOpenJobsBudgetGuardsReissueGuardsAndSiblingConflict)
	t.Run("offlineIdempotentReplayAndDecisionIDConflictForReissueAndConfirm", s.testOfflineIdempotentReplayAndDecisionIDConflictForReissueAndConfirm)
	t.Run("decisionHistoryDistinctFieldsAndTemplateVersions", s.testDecisionHistoryDistinctFieldsAndTemplateVersions)
	t.Run("providerErrorRedactionInterruptAndRemoteOnlyInspect", s.testProviderErrorRedactionInterruptAndRemoteOnlyInspect)
	t.Run("remoteSourceDriftConflictVsUnavailable", s.testRemoteSourceDriftConflictVsUnavailable)
	t.Run("operatorAssertedConfirmAccepted", s.testOperatorAssertedConfirmAccepted)
}

func (s *mailRecoverySuite) testInspectDuringCompletion(t *testing.T) {
	ctx := t.Context()
	_, id := s.createInvitation(t, "snapshot@example.test")
	cfg := s.workerPool.Config()
	cfg.ConnConfig.Tracer = &queryHook{
		startMatch: "FROM app.river_job",
		onStart: func() {
			s.runUntil(t, "SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1", id)
		},
	}
	reader, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	defer reader.Close()
	before, err := mailrecover.Inspect(ctx, reader, id, mailrecover.Handler{})
	check(t, err)
	after, err := mailrecover.Inspect(ctx, s.workerPool, id, mailrecover.Handler{})
	check(t, err)
	if before.Status != "pending" || before.JobState != "available" ||
		after.Status != "accepted" || after.JobState != "completed" || after.ProviderMessageID == "" {
		t.Fatalf("mixed delivery and job snapshots: %s/%s then %s/%s", before.Status, before.JobState, after.Status, after.JobState)
	}
}

func (s *mailRecoverySuite) testInspectStoredFailureReasons(t *testing.T) {
	ctx := t.Context()
	_, id := s.createInvitation(t, "historical@example.test")
	_, err := s.admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args->>'delivery_id'=$1", id)
	check(t, err)
	s.mailSrv.QueueFor(id, mailtest.Action{DropAfterAccept: true})
	s.runUntil(t, `SELECT state='discarded' FROM app.river_job WHERE args->>'delivery_id'=$1`, id)

	const marker = "mail_private_marker"
	for _, raw := range []string{marker, marker + ": mail_unconfirmed"} {
		_, err = s.admin.Exec(ctx, "UPDATE app.mail_deliveries SET last_error_code=$2 WHERE delivery_id=$1", id, raw)
		check(t, err)
		report, err := mailrecover.Inspect(ctx, s.workerPool, id, s.handler)
		check(t, err)
		if report.Status != "uncertain" || !report.HadUncertain || report.LastErrorCode != "mail_unknown" {
			t.Fatal("inspect must mask unknown codes and preserve uncertainty")
		}
		var unchanged bool
		check(t, s.admin.QueryRow(ctx, "SELECT last_error_code=$2 FROM app.mail_deliveries WHERE delivery_id=$1", id, raw).Scan(&unchanged))
		if !unchanged {
			t.Fatal("inspection rewrote historical evidence")
		}
	}
	dispose := mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: id, Action: mailrecover.ActionDispose,
		Actor: "ops-inv", Reason: "stop recovery", DependentOutcome: "no further send",
		ExpectedStatus: "uncertain", ExpectedAttempt: 1, ExpectedJobState: "discarded", ExpectedJobAttempt: 1,
	}
	for _, replay := range []bool{false, true} {
		report, err := mailrecover.Run(ctx, s.workerPool, dispose, s.handler)
		check(t, err)
		if report.AlreadyApplied != replay || !report.Closed || !report.HadUncertain || report.LastErrorCode != "mail_unknown" {
			t.Fatal("decision report must mask unknown codes and preserve uncertainty")
		}
	}
}

func (s *mailRecoverySuite) testRemoteReissueCommittedDuringLookup(t *testing.T) {
	ctx := t.Context()
	const recipient = "reissue-race@example.test"
	_, id := s.createInvitation(t, recipient)
	_, err := s.admin.Exec(ctx, "UPDATE app.mail_deliveries SET send_by=now()-interval '1 minute' WHERE delivery_id=$1", id)
	check(t, err)
	approval := mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: id, Action: mailrecover.ActionReissue,
		Actor: "ops-inv", Reason: "expired before dispatch", DependentOutcome: "send replacement",
		ExpectedStatus: "pending", ExpectedJobState: "available",
		ReissueSendBy: time.Now().UTC().Add(time.Hour),
	}
	remote := func(pool *pgxpool.Pool) mailrecover.Handler {
		return mailrecover.Handler{PrepareRemote: func(_ context.Context, d mailworker.Delivery) (mailworker.Prepared, error) {
			if pool.Stat().AcquiredConns() != 0 {
				t.Error("recovery held a database connection during remote preparation")
			}
			return prepare.Render(d, recipient)
		}}
	}
	var first mailrecover.Report
	cfg := s.workerPool.Config()
	cfg.ConnConfig.Tracer = &queryHook{
		startMatch: "FROM app.mail_deliveries",
		onStart: func() {
			var runErr error
			first, runErr = mailrecover.Run(ctx, s.workerPool, approval, remote(s.workerPool))
			check(t, runErr)
		},
	}
	reader, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	defer reader.Close()
	replay, err := mailrecover.Run(ctx, reader, approval, remote(reader))
	check(t, err)
	if !replay.AlreadyApplied || first.ReplacementDeliveryID == "" || replay.ReplacementDeliveryID != first.ReplacementDeliveryID {
		t.Fatalf("replayed decision did not return the same replacement: first=%q replay=%q", first.ReplacementDeliveryID, replay.ReplacementDeliveryID)
	}
}

func (s *mailRecoverySuite) testPreviouslyAcceptedPastWindowVerifiedAndConfirmedViaBinary(t *testing.T) {
	ctx := t.Context()
	_, otherDel := s.createInvitation(t, "other-accepted@example.test")
	s.runUntil(t, `SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1`, otherDel)
	otherStored, ok := s.mailSrv.ByKey(otherDel)
	if !ok {
		t.Fatal("missing other stored email")
	}

	_, del1, stored1 := s.escalatePastWindow(t, "past-window@example.test")
	callsBefore := s.mailSrv.Calls()
	acceptedBefore := len(s.mailSrv.Accepted())
	retrievesBefore := s.mailSrv.RetrieveCalls()

	_, err := mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: del1, Action: mailrecover.ActionConfirmAccepted,
		Actor: "ops-inv", Reason: "wrong message id pasted",
		ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ProviderName: "resend", ProviderMessageID: otherStored.ID, RequireProviderCheck: true,
	}, s.handler)
	if !errors.Is(err, mailrecover.ErrIneligible) {
		t.Fatalf("wrong provider_message_id got %v, want ErrIneligible", err)
	}

	wrongAcctCfg := s.mailSrv.OperatorConfig("Invitations <no-reply@example.test>")
	wrongAcctCfg.AccountID = "wrong-account"
	wrongAcctClient := newResendClient(t, wrongAcctCfg)
	wrongScopeHandler := s.handler
	wrongScopeHandler.Verify = resendcmd.NewVerifier(wrongAcctClient)
	_, err = mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: del1, Action: mailrecover.ActionConfirmAccepted,
		Actor: "ops-inv", Reason: "wrong account scope",
		ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ProviderName: "resend", ProviderMessageID: stored1.ID, RequireProviderCheck: true,
	}, wrongScopeHandler)
	if !errors.Is(err, mailrecover.ErrIneligible) {
		t.Fatalf("wrong account scope got %v, want ErrIneligible", err)
	}

	workDir := t.TempDir()
	approvalPath := writeJSONFile(t, workDir, "approval.json", mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: del1, Action: mailrecover.ActionConfirmAccepted,
		Actor: "ops-inv", Reason: "verified in resend dashboard",
		EvidenceRef:    "inc-101",
		ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ProviderName: "resend", ProviderMessageID: stored1.ID, RequireProviderCheck: true,
	})
	cfgPath := writeJSONFile(t, workDir, "recover.json", map[string]any{
		"Postgres":     s.workerCfg,
		"Operator":     "ops-inv",
		"ApprovalFile": approvalPath,
		"OperatorMail": s.mailSrv.OperatorConfig("Invitations <no-reply@example.test>"),
	})

	stdout, err := exec.CommandContext(ctx, s.recoverBin, "-f", cfgPath).Output()
	if err != nil {
		t.Fatalf("invitations mail-recover failed: %v", err)
	}
	if strings.Contains(string(stdout), "@example.test") ||
		strings.Contains(string(stdout), s.mailSrv.APIKey) ||
		strings.Contains(string(stdout), s.mailSrv.OperatorAPIKey) {
		t.Fatalf("mail-recover output leaked sensitive data: %s", stdout)
	}
	var rep mailrecover.Report
	check(t, json.Unmarshal(stdout, &rep))
	if rep.Status != "accepted" || rep.ProviderMessageID != stored1.ID || rep.UncertainSince == nil || !rep.Closed {
		t.Fatalf("unexpected confirm_accepted report: %+v", rep)
	}
	if s.mailSrv.Calls() != callsBefore || len(s.mailSrv.Accepted()) != acceptedBefore || s.mailSrv.RetrieveCalls()-retrievesBefore < 2 {
		t.Fatalf("unexpected provider traffic: calls=%d accepted=%d retrieves=%d",
			s.mailSrv.Calls()-callsBefore, len(s.mailSrv.Accepted())-acceptedBefore, s.mailSrv.RetrieveCalls()-retrievesBefore)
	}
}

func (s *mailRecoverySuite) testPreviouslyAcceptedWithinWindowExhaustedIdempotentRetry(t *testing.T) {
	ctx := t.Context()
	callsBefore := s.mailSrv.Calls()
	acceptedBefore := len(s.mailSrv.Accepted())

	_, del2 := s.createInvitation(t, "within-window@example.test")
	_, err := s.admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", del2)
	check(t, err)
	s.mailSrv.QueueFor(del2, mailtest.Action{DropAfterAccept: true})
	s.runUntil(t, `SELECT d.status='uncertain' AND j.state='discarded'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, del2)

	_, err = mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: del2, Action: mailrecover.ActionRetry,
		Actor: "ops-inv", Reason: "plain retry must fail",
		ExpectedStatus: "uncertain", ExpectedAttempt: 1,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
	}, s.handler)
	if !errors.Is(err, mailrecover.ErrDenied) {
		t.Fatalf("plain retry on uncertain returned %v, want ErrDenied", err)
	}

	wrongAcctCfg := s.mailSrv.Config("Invitations <no-reply@example.test>")
	wrongAcctCfg.AccountID = "other-resend-account"
	wrongAcctTransport := newResendClient(t, wrongAcctCfg)
	wrongScopeHandler := s.handler
	wrongScopeHandler.Transport = wrongAcctTransport
	callsBeforeWrongScope := s.mailSrv.Calls()
	_, err = mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: del2, Action: mailrecover.ActionRetryIdempotent,
		Actor: "ops-inv", Reason: "must reject mismatched dedupe scope",
		ExpectedStatus: "uncertain", ExpectedAttempt: 1,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
	}, wrongScopeHandler)
	if !errors.Is(err, mailrecover.ErrIneligible) {
		t.Fatalf("retry_idempotent with different account dedupe scope returned %v, want ErrIneligible", err)
	}
	if s.mailSrv.Calls() != callsBeforeWrongScope {
		t.Fatalf("mismatched dedupe scope retry_idempotent contacted provider %d times", s.mailSrv.Calls()-callsBeforeWrongScope)
	}

	rep, err := mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: del2, Action: mailrecover.ActionRetryIdempotent,
		Actor: "ops-inv", Reason: "replay inside 22h window",
		ExpectedStatus: "uncertain", ExpectedAttempt: 1,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
	}, s.handler)
	check(t, err)
	if rep.JobState != "available" || rep.JobMaxAttempts != 2 {
		t.Fatalf("unexpected retry_idempotent report: %+v", rep)
	}
	s.runUntil(t, `SELECT d.status='accepted' AND d.provider_replayed=true AND d.attempt_count=2 AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, del2)

	if s.mailSrv.Calls()-callsBefore != 2 || len(s.mailSrv.Accepted())-acceptedBefore != 1 {
		t.Fatalf("expected 2 POST calls and 1 unique accepted email, got calls=%d accepted=%d",
			s.mailSrv.Calls()-callsBefore, len(s.mailSrv.Accepted())-acceptedBefore)
	}
}

func (s *mailRecoverySuite) testDispatchingDiscardedWithNullUncertainSinceFencesZombie(t *testing.T) {
	ctx := t.Context()
	_, del3 := s.createInvitation(t, "dispatching-crash@example.test")
	_, err := s.admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", del3)
	check(t, err)
	s.mailSrv.QueueFor(del3, mailtest.Action{DropAfterAccept: true})
	s.runUntil(t, `SELECT d.status='uncertain' AND j.state='discarded'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, del3)
	stored3, ok := s.mailSrv.ByKey(del3)
	if !ok {
		t.Fatal("missing stored3")
	}

	_, err = s.admin.Exec(ctx, `UPDATE app.mail_deliveries
		SET status='dispatching', active_attempt_id=$2, uncertain_since=NULL,
			last_attempted_at=clock_timestamp()
		WHERE delivery_id=$1`, del3, uuid.New().String())
	check(t, err)

	strictSettle := s.handler
	strictSettle.DispatchSettleWait = time.Minute
	_, err = mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: del3, Action: mailrecover.ActionDispose,
		Actor: "ops-inv", Reason: "too early while dispatch may still be in flight",
		DependentOutcome: "should block",
		ExpectedStatus:   "dispatching", ExpectedAttempt: 1,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 1,
	}, strictSettle)
	if !errors.Is(err, mailrecover.ErrRunning) {
		t.Fatalf("dispose within settle wait returned %v, want ErrRunning", err)
	}

	_, err = s.admin.Exec(ctx, `UPDATE app.mail_deliveries
		SET last_attempted_at=now()-interval '23 hours'
		WHERE delivery_id=$1`, del3)
	check(t, err)
	_, err = mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: del3, Action: mailrecover.ActionRetryIdempotent,
		Actor: "ops-inv", Reason: "past 22h from last_attempted_at",
		ExpectedStatus: "dispatching", ExpectedAttempt: 1,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
	}, s.handler)
	if !errors.Is(err, mailrecover.ErrIneligible) {
		t.Fatalf("retry_idempotent past 22h on dispatching returned %v, want ErrIneligible", err)
	}

	rep, err := mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: del3, Action: mailrecover.ActionConfirmAccepted,
		Actor: "ops-inv", Reason: "verified after tx2 crash",
		ExpectedStatus: "dispatching", ExpectedAttempt: 1,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 1,
		ProviderName: "resend", ProviderMessageID: stored3.ID, RequireProviderCheck: true,
	}, s.handler)
	check(t, err)
	if rep.Status != "accepted" || rep.ProviderMessageID != stored3.ID {
		t.Fatalf("unexpected dispatching confirm report: %+v", rep)
	}
	var activeNil bool
	check(t, s.admin.QueryRow(ctx, "SELECT active_attempt_id IS NULL FROM app.mail_deliveries WHERE delivery_id=$1", del3).Scan(&activeNil))
	if !activeNil {
		t.Fatal("confirm_accepted did not clear active_attempt_id")
	}
}

func (s *mailRecoverySuite) testProcedureFailureBeforeAndAtCommit(t *testing.T) {
	ctx := t.Context()
	_, delAbort := s.createInvitation(t, "abort-before-commit@example.test")
	_, err := s.admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", delAbort)
	check(t, err)
	s.mailSrv.QueueFor(delAbort, mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"})
	s.runUntil(t, `SELECT d.status='retryable' AND j.state='discarded'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, delAbort)

	abortCtx, abortCancel := context.WithCancel(ctx)
	defer abortCancel()
	abortCfg := s.workerPool.Config()
	abortCfg.ConnConfig.Tracer = &commitTracer{onCommit: abortCancel}
	abortPool, err := pgxpool.NewWithConfig(ctx, abortCfg)
	check(t, err)
	defer abortPool.Close()

	approval := mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delAbort, Action: mailrecover.ActionRetry,
		Actor: "ops-inv", Reason: "rate limit cleared",
		ExpectedStatus: "retryable", ExpectedAttempt: 1,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
	}
	if _, err := mailrecover.Run(abortCtx, abortPool, approval, s.handler); !errors.Is(err, mailrecover.ErrUnavailable) {
		t.Fatalf("pre-commit cancel returned %v, want ErrUnavailable", err)
	}
	var decisions int
	var jobState string
	var maxAttempts int
	check(t, s.admin.QueryRow(ctx, "SELECT count(*) FROM app.mail_delivery_recovery WHERE delivery_id=$1", delAbort).Scan(&decisions))
	check(t, s.admin.QueryRow(ctx, "SELECT state::text, max_attempts FROM app.river_job WHERE args @> jsonb_build_object('delivery_id', $1::text)", delAbort).Scan(&jobState, &maxAttempts))
	if decisions != 0 || jobState != "discarded" || maxAttempts != 1 {
		t.Fatalf("pre-commit abort left partial state: decisions=%d state=%s max_attempts=%d", decisions, jobState, maxAttempts)
	}

	tracer := &commitTracer{}
	gate, tracedPool := openGatedPool(t, s.cluster, "invitations_worker", "invitations", true, tracer)
	tracer.onCommit = gate.Hold

	doneErr := make(chan error, 1)
	var runWG sync.WaitGroup
	runWG.Go(func() {
		_, runErr := mailrecover.Run(ctx, tracedPool, approval, s.handler)
		doneErr <- runErr
	})
	defer func() {
		gate.Drop()
		runWG.Wait()
	}()
	gate.Wait(t)
	gate.Drop()
	runWG.Wait()
	if err := <-doneErr; !errors.Is(err, mailrecover.ErrOutcomeUnknown) {
		t.Fatalf("lost commit reply returned %v, want ErrOutcomeUnknown", err)
	}

	inspected, err := mailrecover.Inspect(ctx, s.workerPool, delAbort, s.handler)
	check(t, err)
	if inspected.JobState != "available" || inspected.JobMaxAttempts != 2 || len(inspected.Decisions) != 1 || inspected.Decisions[0].DecisionID != approval.ID {
		t.Fatalf("inspect after lost commit missed committed decision: %+v", inspected)
	}

	replayed, err := mailrecover.Run(ctx, s.workerPool, approval, s.handler)
	check(t, err)
	if !replayed.AlreadyApplied || replayed.JobMaxAttempts != 2 || replayed.OperatorRetries != 1 {
		t.Fatalf("same decision_id replay duplicated effect: %+v", replayed)
	}

	mutated := approval
	mutated.Reason = "different reason under same decision_id"
	if _, err := mailrecover.Run(ctx, s.workerPool, mutated, s.handler); !errors.Is(err, mailrecover.ErrConflict) {
		t.Fatalf("reused decision_id with different fields returned %v, want ErrConflict", err)
	}

	s.runUntil(t, `SELECT status='accepted' AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$1`, delAbort)

	afterDone, err := mailrecover.Run(ctx, s.workerPool, approval, s.handler)
	check(t, err)
	if !afterDone.AlreadyApplied || afterDone.Status != "accepted" || afterDone.JobState != "completed" ||
		afterDone.JobMaxAttempts != 2 || afterDone.OperatorRetries != 1 {
		t.Fatalf("replay after completion reopened or mutated delivery: %+v", afterDone)
	}
	expect(t, s.admin, `SELECT state='completed' AND finalized_at IS NOT NULL AND max_attempts=2
		FROM app.river_job WHERE args @> jsonb_build_object('delivery_id', $1::text)`, delAbort)
	expect(t, s.admin, `SELECT count(*)=1 FROM app.mail_delivery_recovery WHERE delivery_id=$1`, delAbort)
}

func (s *mailRecoverySuite) testConcurrentOperatorsRunningWorkerAndLateConfirmation(t *testing.T) {
	ctx := t.Context()
	_, delRace := s.createInvitation(t, "race-reissue@example.test")
	s.mailSrv.QueueFor(delRace, mailtest.Action{Status: 422, ErrorName: "validation_error"})
	s.runUntil(t, `SELECT status='failed_permanent' FROM app.mail_deliveries WHERE delivery_id=$1`, delRace)

	type raceOutcome struct {
		rep mailrecover.Report
		err error
	}
	start := make(chan struct{})
	results := make(chan raceOutcome, 2)
	var reissueWG sync.WaitGroup
	for _, actor := range []string{"ops-a", "ops-b"} {
		reissueWG.Go(func() {
			<-start
			rep, err := mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
				ID: uuid.New().String(), DeliveryID: delRace, Action: mailrecover.ActionReissue,
				Actor: actor, Reason: "concurrent reissue",
				DependentOutcome: "one replacement authorized",
				ExpectedStatus:   "failed_permanent", ExpectedAttempt: 1,
				ExpectedJobState: "cancelled", ExpectedJobAttempt: 1,
				ReissueSendBy: time.Now().UTC().Add(time.Hour),
			}, s.handler)
			results <- raceOutcome{rep: rep, err: err}
		})
	}
	close(start)
	reissueWG.Wait()
	r1, r2 := <-results, <-results
	oneWon := (r1.err == nil && errors.Is(r2.err, mailrecover.ErrConflict)) ||
		(r2.err == nil && errors.Is(r1.err, mailrecover.ErrConflict))
	if !oneWon {
		t.Fatalf("concurrent reissue race: err1=%v err2=%v", r1.err, r2.err)
	}
	winnerRepl := r1.rep.ReplacementDeliveryID
	if r2.err == nil {
		winnerRepl = r2.rep.ReplacementDeliveryID
	}
	var reissueRows int
	check(t, s.admin.QueryRow(ctx, "SELECT count(*) FROM app.mail_delivery_recovery WHERE delivery_id=$1 AND action='reissue'", delRace).Scan(&reissueRows))
	if reissueRows != 1 {
		t.Fatalf("expected 1 reissue row, got %d", reissueRows)
	}
	s.runUntil(t, `SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1`, winnerRepl)

	_, delRunning := s.createInvitation(t, "running-worker@example.test")
	started := make(chan struct{})
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	s.mailSrv.QueueFor(delRunning, mailtest.Action{Started: started, Block: release})
	workerDone, workerErrFn, stopWorker := startBackground(t, ctx, func(runCtx context.Context) error {
		return s.mailWorker.Run(runCtx, s.workerPool, s.workerClient, 2, 2*time.Second)
	})
	defer releaseOnce()

	waitCtx, waitCancel := context.WithTimeout(ctx, 15*time.Second)
	select {
	case <-started:
	case <-workerDone:
		waitCancel()
		t.Fatalf("worker exited before reaching provider: %v", workerErrFn())
	case <-waitCtx.Done():
		waitCancel()
		t.Fatal("timed out waiting for running worker to reach provider")
	}
	waitCancel()

	_, err := mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delRunning, Action: mailrecover.ActionDispose,
		Actor: "ops-inv", Reason: "must not dispose while running",
		DependentOutcome: "blocked",
		ExpectedStatus:   "dispatching", ExpectedAttempt: 1,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 1,
	}, s.handler)
	_, retryRunningErr := mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delRunning, Action: mailrecover.ActionRetry,
		Actor: "ops-inv", Reason: "must not retry while running",
		ExpectedStatus: "pending", ExpectedAttempt: 0,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
	}, s.handler)
	if !errors.Is(err, mailrecover.ErrRunning) || !errors.Is(retryRunningErr, mailrecover.ErrRunning) {
		t.Fatalf("actions during running job returned dispose=%v retry=%v, want ErrRunning", err, retryRunningErr)
	}
	expect(t, s.admin, `SELECT count(*)=0 FROM app.mail_delivery_recovery WHERE delivery_id=$1`, delRunning)
	releaseOnce()
	awaitSQLOrDone(t, ctx, s.admin, workerDone, workerErrFn, 15*time.Second, 15*time.Millisecond,
		"SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1", delRunning)
	check(t, stopWorker())

	_, delLate, storedLate := s.escalatePastWindow(t, "late-confirm@example.test")
	reissuedLate, err := mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delLate, Action: mailrecover.ActionReissue,
		Actor: "ops-inv", Reason: "owner accepted duplicate risk after expiry",
		DependentOutcome: "possible duplicate accepted",
		RiskAcknowledged: true,
		ExpectedStatus:   "needs_reconciliation", ExpectedAttempt: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ReissueSendBy: time.Now().UTC().Add(time.Hour),
	}, s.handler)
	check(t, err)
	if reissuedLate.ReplacementDeliveryID == "" {
		t.Fatal("missing replacement delivery ID")
	}

	lateRep, err := mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delLate, Action: mailrecover.ActionConfirmAccepted,
		Actor: "ops-inv", Reason: "late provider evidence arrived after reissue",
		ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ProviderName: "resend", ProviderMessageID: storedLate.ID, RequireProviderCheck: true,
	}, s.handler)
	check(t, err)
	if lateRep.Status != "accepted" || !lateRep.DuplicateRisk || lateRep.UncertainSince == nil {
		t.Fatalf("unexpected late confirmation report: %+v", lateRep)
	}

	sameLate, err := mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delLate, Action: mailrecover.ActionConfirmAccepted,
		Actor: "ops-inv", Reason: "duplicate confirmation same id",
		EvidenceRef:    "ticket-202",
		ExpectedStatus: "accepted", ExpectedAttempt: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ProviderName: "resend", ProviderMessageID: storedLate.ID,
	}, s.handler)
	check(t, err)
	if !sameLate.AlreadyApplied {
		t.Fatalf("expected AlreadyApplied on identical late confirm: %+v", sameLate)
	}

	_, err = mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delLate, Action: mailrecover.ActionConfirmAccepted,
		Actor: "ops-inv", Reason: "conflicting provider id",
		EvidenceRef:    "ticket-203",
		ExpectedStatus: "accepted", ExpectedAttempt: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ProviderName: "resend", ProviderMessageID: "resend-other-id",
	}, s.handler)
	if !errors.Is(err, mailrecover.ErrConflict) {
		t.Fatalf("conflicting provider_message_id returned %v, want ErrConflict", err)
	}

	inspectedLate, err := mailrecover.Inspect(ctx, s.workerPool, delLate, s.handler)
	check(t, err)
	if !inspectedLate.DuplicateRisk {
		t.Fatalf("Inspect dropped DuplicateRisk on late-confirmed reissued delivery: %+v", inspectedLate)
	}
	s.runUntil(t, `SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1`, reissuedLate.ReplacementDeliveryID)

	_, delRetryRace := s.createInvitation(t, "race-retry@example.test")
	_, err = s.admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", delRetryRace)
	check(t, err)
	s.mailSrv.QueueFor(delRetryRace, mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"})
	s.runUntil(t, `SELECT d.status='retryable' AND j.state='discarded'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, delRetryRace)

	callsBeforeRetryRace := s.mailSrv.Calls()
	retryStart := make(chan struct{})
	retryResults := make(chan raceOutcome, 2)
	var retryWG sync.WaitGroup
	for _, actor := range []string{"ops-a", "ops-b"} {
		retryWG.Go(func() {
			<-retryStart
			rep, runErr := mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
				ID: uuid.New().String(), DeliveryID: delRetryRace, Action: mailrecover.ActionRetry,
				Actor: actor, Reason: "concurrent retry",
				ExpectedStatus: "retryable", ExpectedAttempt: 1,
				ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
			}, s.handler)
			retryResults <- raceOutcome{rep: rep, err: runErr}
		})
	}
	close(retryStart)
	retryWG.Wait()
	rr1, rr2 := <-retryResults, <-retryResults
	oneRetryWon := (rr1.err == nil && errors.Is(rr2.err, mailrecover.ErrIneligible)) ||
		(rr2.err == nil && errors.Is(rr1.err, mailrecover.ErrIneligible))
	if !oneRetryWon {
		t.Fatalf("concurrent retry race: err1=%v err2=%v", rr1.err, rr2.err)
	}
	expect(t, s.admin, `SELECT max_attempts=2 AND state='available' FROM app.river_job WHERE args @> jsonb_build_object('delivery_id', $1::text)`, delRetryRace)
	expect(t, s.admin, `SELECT count(*)=1 FROM app.mail_delivery_recovery WHERE delivery_id=$1`, delRetryRace)
	s.runUntil(t, `SELECT status='accepted' AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$1`, delRetryRace)
	if s.mailSrv.Calls()-callsBeforeRetryRace != 1 {
		t.Fatalf("concurrent retry delivered %d provider calls, want 1", s.mailSrv.Calls()-callsBeforeRetryRace)
	}
}

func (s *mailRecoverySuite) testDispatchingIdempotentRetryFencesZombieAndSettles(t *testing.T) {
	ctx := t.Context()
	callsBefore := s.mailSrv.Calls()
	acceptedBefore := len(s.mailSrv.Accepted())

	_, delDisp := s.createInvitation(t, "dispatching-retry-idem@example.test")
	_, err := s.admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", delDisp)
	check(t, err)
	s.mailSrv.QueueFor(delDisp, mailtest.Action{DropAfterAccept: true})
	s.runUntil(t, `SELECT d.status='uncertain' AND j.state='discarded'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, delDisp)

	_, err = s.admin.Exec(ctx, `UPDATE app.mail_deliveries
		SET status='dispatching', active_attempt_id=$2, uncertain_since=NULL, last_attempted_at=now()-interval '5 minutes'
		WHERE delivery_id=$1`, delDisp, uuid.New().String())
	check(t, err)
	rep, err := mailrecover.Run(ctx, s.workerPool, mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: delDisp, Action: mailrecover.ActionRetryIdempotent,
		Actor: "ops-inv", Reason: "settled dispatching fenced before retry",
		ExpectedStatus: "dispatching", ExpectedAttempt: 1,
		ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
	}, s.handler)
	check(t, err)
	if rep.Status != "uncertain" || rep.UncertainSince == nil || rep.JobState != "available" {
		t.Fatalf("retry_idempotent on dispatching did not fence row: %+v", rep)
	}
	var fenced bool
	check(t, s.admin.QueryRow(ctx, `SELECT status='uncertain' AND active_attempt_id IS NULL AND uncertain_since IS NOT NULL
		FROM app.mail_deliveries WHERE delivery_id=$1`, delDisp).Scan(&fenced))
	if !fenced {
		t.Fatal("dispatching row was not fenced before worker retry")
	}
	s.runUntil(t, `SELECT d.status='accepted' AND d.provider_replayed=true AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, delDisp)
	if s.mailSrv.Calls()-callsBefore != 2 || len(s.mailSrv.Accepted())-acceptedBefore != 1 {
		t.Fatalf("expected 2 POST calls and 1 accepted email, got calls=%d accepted=%d",
			s.mailSrv.Calls()-callsBefore, len(s.mailSrv.Accepted())-acceptedBefore)
	}
}
