//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/examples/invitations/jobs/producer"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/mailtest"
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

func resendVerify(opClient *resend.Client) func(context.Context, string, string) (mailrecover.VerifiedMessage, error) {
	return func(ctx context.Context, deliveryID, providerMessageID string) (mailrecover.VerifiedMessage, error) {
		status, err := opClient.VerifyDelivery(ctx, deliveryID, providerMessageID)
		if err != nil {
			return mailrecover.VerifiedMessage{}, err
		}
		return mailrecover.VerifiedMessage{
			ProviderName:      opClient.ProviderName(),
			ProviderMessageID: status.ID,
			DedupeScope:       opClient.DedupeScope(),
			DeliveryIDTag:     deliveryID,
			AcceptedAt:        status.AcceptedTime(),
		}, nil
	}
}

func TestInvitationMailRecovery(t *testing.T) {
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../jobs")

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("invitations"))
	check(t, err)
	defer admin.Close(t.Context())
	appPool, err := postgres.NewPool(ctx, "invitations", cluster.Config("invitations_app"))
	check(t, err)
	defer appPool.Close()
	workerCfg := cluster.Config("invitations_worker")
	workerPool, err := postgres.NewWorkerPool(ctx, "invitations", workerCfg)
	check(t, err)
	defer workerPool.Close()

	enqueue, err := producer.New()
	check(t, err)
	mailSrv := mailtest.Start(t)
	workerClient, err := resend.New(mailSrv.Config("Invitations <no-reply@example.test>"))
	check(t, err)
	opClient, err := resend.New(mailSrv.OperatorConfig("Invitations <no-reply@example.test>"))
	check(t, err)

	createInvitation := func(tb *testing.T, email string) (string, string) {
		tb.Helper()
		invID := uuid.NewString()
		tx, err := appPool.Begin(ctx)
		check(tb, err)
		_, err = tx.Exec(ctx, `INSERT INTO app.invitations (id, team_id, created_by, email)
			VALUES ($1, gen_random_uuid(), gen_random_uuid(), $2)`, invID, email)
		if err == nil {
			err = enqueue(ctx, tx, invID)
		}
		if err != nil {
			_ = tx.Rollback(ctx)
			tb.Fatal(err)
		}
		check(tb, tx.Commit(ctx))
		var deliveryID string
		check(tb, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", invID).Scan(&deliveryID))
		return invID, deliveryID
	}

	mailWorker := resendworker.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}

	runUntil := func(tb *testing.T, cond string, args ...any) {
		tb.Helper()
		run, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- mailWorker.Run(run, workerPool, workerClient, 2, 2*time.Second) }()
		defer func() {
			stop()
			check(tb, <-done)
		}()
		for {
			var matched bool
			check(tb, admin.QueryRow(ctx, cond, args...).Scan(&matched))
			if matched {
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
	}

	handler := mailrecover.Handler{
		Prepare:            prepare.Prepare,
		Transport:          workerClient,
		Verify:             resendVerify(opClient),
		CheckAccess:        prepare.CheckSourceAccess,
		DispatchSettleWait: 10 * time.Millisecond,
	}

	t.Run("inspectDuringCompletion", func(t *testing.T) {
		_, id := createInvitation(t, "snapshot@example.test")
		cfg := workerPool.Config()
		cfg.ConnConfig.Tracer = &queryHook{
			startMatch: "FROM app.river_job",
			onStart: func() {
				runUntil(t, "SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1", id)
			},
		}
		reader, err := pgxpool.NewWithConfig(ctx, cfg)
		check(t, err)
		defer reader.Close()
		before, err := mailrecover.Inspect(ctx, reader, id, mailrecover.Handler{})
		check(t, err)
		after, err := mailrecover.Inspect(ctx, workerPool, id, mailrecover.Handler{})
		check(t, err)
		if before.Status != "pending" || before.JobState != "available" ||
			after.Status != "accepted" || after.JobState != "completed" || after.ProviderMessageID == "" {
			t.Fatalf("mixed delivery and job snapshots: %s/%s then %s/%s", before.Status, before.JobState, after.Status, after.JobState)
		}
	})

	t.Run("inspectStoredFailureReasons", func(t *testing.T) {
		_, id := createInvitation(t, "historical@example.test")
		_, err := admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args->>'delivery_id'=$1", id)
		check(t, err)
		mailSrv.QueueFor(id, mailtest.Action{DropAfterAccept: true})
		runUntil(t, `SELECT state='discarded' FROM app.river_job WHERE args->>'delivery_id'=$1`, id)

		const marker = "mail_private_marker"
		for _, raw := range []string{marker, marker + ": mail_unconfirmed"} {
			_, err = admin.Exec(ctx, "UPDATE app.mail_deliveries SET last_error_code=$2 WHERE delivery_id=$1", id, raw)
			check(t, err)
			report, err := mailrecover.Inspect(ctx, workerPool, id, handler)
			check(t, err)
			if report.Status != "uncertain" || !report.HadUncertain || report.LastErrorCode != "mail_unknown" {
				t.Fatal("inspect must mask unknown codes and preserve uncertainty")
			}
			var unchanged bool
			check(t, admin.QueryRow(ctx, "SELECT last_error_code=$2 FROM app.mail_deliveries WHERE delivery_id=$1", id, raw).Scan(&unchanged))
			if !unchanged {
				t.Fatal("inspection rewrote historical evidence")
			}
		}
		dispose := mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: id, Action: mailrecover.ActionDispose,
			Actor: "ops-inv", Reason: "stop recovery", DependentOutcome: "no further send",
			ExpectedStatus: "uncertain", ExpectedAttempt: 1, ExpectedJobState: "discarded", ExpectedJobAttempt: 1,
		}
		for _, replay := range []bool{false, true} {
			report, err := mailrecover.Run(ctx, workerPool, dispose, handler)
			check(t, err)
			if report.AlreadyApplied != replay || !report.Closed || !report.HadUncertain || report.LastErrorCode != "mail_unknown" {
				t.Fatal("decision report must mask unknown codes and preserve uncertainty")
			}
		}
	})

	t.Run("remoteReissueCommittedDuringLookup", func(t *testing.T) {
		const email = "reissue-race@example.test"
		_, id := createInvitation(t, email)
		_, err := admin.Exec(ctx, "UPDATE app.mail_deliveries SET send_by=now()-interval '1 minute' WHERE delivery_id=$1", id)
		check(t, err)
		approval := mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: id, Action: mailrecover.ActionReissue,
			Actor: "ops-inv", Reason: "expired before dispatch", DependentOutcome: "send replacement",
			ExpectedStatus: "pending", ExpectedJobState: "available",
			ReissueSendBy: time.Now().UTC().Add(time.Hour),
		}
		remote := func(pool *pgxpool.Pool) mailrecover.Handler {
			return mailrecover.Handler{PrepareRemote: func(_ context.Context, d mailworker.Delivery) (mailworker.Prepared, error) {
				if pool.Stat().AcquiredConns() != 0 {
					t.Error("recovery held a database connection during remote preparation")
				}
				return prepare.Render(d, email)
			}}
		}
		var first mailrecover.Report
		cfg := workerPool.Config()
		cfg.ConnConfig.Tracer = &queryHook{
			startMatch: "FROM app.mail_deliveries",
			onStart: func() {
				var runErr error
				first, runErr = mailrecover.Run(ctx, workerPool, approval, remote(workerPool))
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
	})

	t.Run("previouslyAcceptedPastWindowVerifiedAndConfirmedViaBinary", func(t *testing.T) {
		_, otherDel := createInvitation(t, "other-accepted@example.test")
		runUntil(t, `SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1`, otherDel)
		otherStored, ok := mailSrv.ByKey(otherDel)
		if !ok {
			t.Fatal("missing other stored email")
		}

		opOut, err := opClient.Prepare(mailworkerRequest(otherDel, "other-accepted@example.test"))
		check(t, err)
		if _, err := opOut.Send(ctx); err == nil {
			t.Fatal("read-only operator API key unexpectedly succeeded on POST /emails")
		}

		_, del1 := createInvitation(t, "past-window@example.test")
		mailSrv.QueueFor(del1, mailtest.Action{DropAfterAccept: true})
		runUntil(t, `SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$1`, del1)
		stored1, ok := mailSrv.ByKey(del1)
		if !ok {
			t.Fatal("provider did not accept del1 before drop")
		}
		_, err = admin.Exec(ctx, "UPDATE app.mail_deliveries SET uncertain_since=now()-interval '23 hours' WHERE delivery_id=$1", del1)
		check(t, err)
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('delivery_id', $1::text)", del1)
		check(t, err)
		runUntil(t, `SELECT d.status='needs_reconciliation' AND j.state='cancelled'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, del1)

		callsBefore := mailSrv.Calls()
		acceptedBefore := len(mailSrv.Accepted())

		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: del1, Action: mailrecover.ActionConfirmAccepted,
			Actor: "ops-inv", Reason: "wrong message id pasted",
			ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ProviderName: "resend", ProviderMessageID: otherStored.ID, RequireProviderCheck: true,
		}, handler)
		if !errors.Is(err, mailrecover.ErrIneligible) {
			t.Fatalf("wrong provider_message_id got %v, want ErrIneligible", err)
		}

		wrongAcctCfg := mailSrv.OperatorConfig("Invitations <no-reply@example.test>")
		wrongAcctCfg.AccountID = "wrong-account"
		wrongAcctClient, err := resend.New(wrongAcctCfg)
		check(t, err)
		wrongScopeHandler := handler
		wrongScopeHandler.Verify = resendVerify(wrongAcctClient)
		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: del1, Action: mailrecover.ActionConfirmAccepted,
			Actor: "ops-inv", Reason: "wrong account scope",
			ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ProviderName: "resend", ProviderMessageID: stored1.ID, RequireProviderCheck: true,
		}, wrongScopeHandler)
		if !errors.Is(err, mailrecover.ErrIneligible) {
			t.Fatalf("wrong account scope got %v, want ErrIneligible", err)
		}

		binDir := t.TempDir()
		build := exec.CommandContext(ctx, "go", "build", "-o", filepath.Join(binDir, "mail-recover"), "../jobs/cmd/mail-recover")
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("build invitations mail-recover: %v\n%s", err, out)
		}
		approvalPath := filepath.Join(binDir, "approval.json")
		approvalBytes, err := json.Marshal(mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: del1, Action: mailrecover.ActionConfirmAccepted,
			Actor: "ops-inv", Reason: "verified in resend dashboard",
			EvidenceRef:    "inc-101",
			ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ProviderName: "resend", ProviderMessageID: stored1.ID, RequireProviderCheck: true,
		})
		check(t, err)
		check(t, os.WriteFile(approvalPath, approvalBytes, 0o600))
		cfgBytes, err := json.Marshal(map[string]any{
			"Postgres":     workerCfg,
			"Operator":     "ops-inv",
			"ApprovalFile": approvalPath,
			"OperatorMail": mailSrv.OperatorConfig("Invitations <no-reply@example.test>"),
		})
		check(t, err)
		cfgPath := filepath.Join(binDir, "recover.json")
		check(t, os.WriteFile(cfgPath, cfgBytes, 0o600))

		cmd := exec.CommandContext(ctx, filepath.Join(binDir, "mail-recover"), "-f", cfgPath)
		stdout, err := cmd.Output()
		if err != nil {
			t.Fatalf("invitations mail-recover failed: %v", err)
		}
		if strings.Contains(string(stdout), "@example.test") ||
			strings.Contains(string(stdout), mailSrv.APIKey) ||
			strings.Contains(string(stdout), mailSrv.OperatorAPIKey) {
			t.Fatalf("mail-recover output leaked sensitive data: %s", stdout)
		}
		var rep mailrecover.Report
		check(t, json.Unmarshal(stdout, &rep))
		if rep.Status != "accepted" || rep.ProviderMessageID != stored1.ID || rep.UncertainSince == nil || !rep.Closed {
			t.Fatalf("unexpected confirm_accepted report: %+v", rep)
		}
		if mailSrv.Calls() != callsBefore || len(mailSrv.Accepted()) != acceptedBefore || mailSrv.RetrieveCalls() < 2 {
			t.Fatalf("unexpected provider traffic: calls=%d accepted=%d retrieves=%d",
				mailSrv.Calls()-callsBefore, len(mailSrv.Accepted())-acceptedBefore, mailSrv.RetrieveCalls())
		}
	})

	t.Run("previouslyAcceptedWithinWindowExhaustedIdempotentRetry", func(t *testing.T) {
		callsBefore := mailSrv.Calls()
		acceptedBefore := len(mailSrv.Accepted())

		_, del2 := createInvitation(t, "within-window@example.test")
		_, err := admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", del2)
		check(t, err)
		mailSrv.QueueFor(del2, mailtest.Action{DropAfterAccept: true})
		runUntil(t, `SELECT d.status='uncertain' AND j.state='discarded'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, del2)

		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: del2, Action: mailrecover.ActionRetry,
			Actor: "ops-inv", Reason: "plain retry must fail",
			ExpectedStatus: "uncertain", ExpectedAttempt: 1,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
		}, handler)
		if !errors.Is(err, mailrecover.ErrDenied) {
			t.Fatalf("plain retry on uncertain returned %v, want ErrDenied", err)
		}

		wrongAcctCfg := mailSrv.Config("Invitations <no-reply@example.test>")
		wrongAcctCfg.AccountID = "other-resend-account"
		wrongAcctTransport, err := resend.New(wrongAcctCfg)
		check(t, err)
		wrongScopeHandler := handler
		wrongScopeHandler.Transport = wrongAcctTransport
		callsBeforeWrongScope := mailSrv.Calls()
		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: del2, Action: mailrecover.ActionRetryIdempotent,
			Actor: "ops-inv", Reason: "must reject mismatched dedupe scope",
			ExpectedStatus: "uncertain", ExpectedAttempt: 1,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
		}, wrongScopeHandler)
		if !errors.Is(err, mailrecover.ErrIneligible) {
			t.Fatalf("retry_idempotent with different account dedupe scope returned %v, want ErrIneligible", err)
		}
		if mailSrv.Calls() != callsBeforeWrongScope {
			t.Fatalf("mismatched dedupe scope retry_idempotent contacted provider %d times", mailSrv.Calls()-callsBeforeWrongScope)
		}

		rep, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: del2, Action: mailrecover.ActionRetryIdempotent,
			Actor: "ops-inv", Reason: "replay inside 22h window",
			ExpectedStatus: "uncertain", ExpectedAttempt: 1,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
		}, handler)
		check(t, err)
		if rep.JobState != "available" || rep.JobMaxAttempts != 2 {
			t.Fatalf("unexpected retry_idempotent report: %+v", rep)
		}
		runUntil(t, `SELECT d.status='accepted' AND d.provider_replayed=true AND d.attempt_count=2 AND j.state='completed'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, del2)

		if mailSrv.Calls()-callsBefore != 2 || len(mailSrv.Accepted())-acceptedBefore != 1 {
			t.Fatalf("expected 2 POST calls and 1 unique accepted email, got calls=%d accepted=%d",
				mailSrv.Calls()-callsBefore, len(mailSrv.Accepted())-acceptedBefore)
		}
	})

	t.Run("dispatchingDiscardedWithNullUncertainSinceFencesZombie", func(t *testing.T) {
		_, del3 := createInvitation(t, "dispatching-crash@example.test")
		_, err := admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", del3)
		check(t, err)
		mailSrv.QueueFor(del3, mailtest.Action{DropAfterAccept: true})
		runUntil(t, `SELECT d.status='uncertain' AND j.state='discarded'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, del3)
		stored3, ok := mailSrv.ByKey(del3)
		if !ok {
			t.Fatal("missing stored3")
		}

		_, err = admin.Exec(ctx, `UPDATE app.mail_deliveries
			SET status='dispatching', active_attempt_id=$2, uncertain_since=NULL,
				last_attempted_at=clock_timestamp()
			WHERE delivery_id=$1`, del3, uuid.NewString())
		check(t, err)

		strictSettle := handler
		strictSettle.DispatchSettleWait = time.Minute
		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: del3, Action: mailrecover.ActionDispose,
			Actor: "ops-inv", Reason: "too early while dispatch may still be in flight",
			DependentOutcome: "should block",
			ExpectedStatus:   "dispatching", ExpectedAttempt: 1,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1,
		}, strictSettle)
		if !errors.Is(err, mailrecover.ErrRunning) {
			t.Fatalf("dispose within settle wait returned %v, want ErrRunning", err)
		}

		_, err = admin.Exec(ctx, `UPDATE app.mail_deliveries
			SET last_attempted_at=now()-interval '23 hours'
			WHERE delivery_id=$1`, del3)
		check(t, err)
		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: del3, Action: mailrecover.ActionRetryIdempotent,
			Actor: "ops-inv", Reason: "past 22h from last_attempted_at",
			ExpectedStatus: "dispatching", ExpectedAttempt: 1,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
		}, handler)
		if !errors.Is(err, mailrecover.ErrIneligible) {
			t.Fatalf("retry_idempotent past 22h on dispatching returned %v, want ErrIneligible", err)
		}

		rep, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: del3, Action: mailrecover.ActionConfirmAccepted,
			Actor: "ops-inv", Reason: "verified after tx2 crash",
			ExpectedStatus: "dispatching", ExpectedAttempt: 1,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1,
			ProviderName: "resend", ProviderMessageID: stored3.ID, RequireProviderCheck: true,
		}, handler)
		check(t, err)
		if rep.Status != "accepted" || rep.ProviderMessageID != stored3.ID {
			t.Fatalf("unexpected dispatching confirm report: %+v", rep)
		}
		var activeNil bool
		check(t, admin.QueryRow(ctx, "SELECT active_attempt_id IS NULL FROM app.mail_deliveries WHERE delivery_id=$1", del3).Scan(&activeNil))
		if !activeNil {
			t.Fatal("confirm_accepted did not clear active_attempt_id")
		}
	})

	t.Run("procedureFailureBeforeAndAtCommit", func(t *testing.T) {
		_, delAbort := createInvitation(t, "abort-before-commit@example.test")
		_, err := admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", delAbort)
		check(t, err)
		mailSrv.QueueFor(delAbort, mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"})
		runUntil(t, `SELECT d.status='retryable' AND j.state='discarded'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, delAbort)

		abortCtx, abortCancel := context.WithCancel(ctx)
		abortCfg := workerPool.Config()
		abortCfg.ConnConfig.Tracer = &commitTracer{onCommit: abortCancel}
		abortPool, err := pgxpool.NewWithConfig(ctx, abortCfg)
		check(t, err)
		defer abortPool.Close()

		approval := mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delAbort, Action: mailrecover.ActionRetry,
			Actor: "ops-inv", Reason: "rate limit cleared",
			ExpectedStatus: "retryable", ExpectedAttempt: 1,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
		}
		if _, err := mailrecover.Run(abortCtx, abortPool, approval, handler); !errors.Is(err, mailrecover.ErrUnavailable) {
			t.Fatalf("pre-commit cancel returned %v, want ErrUnavailable", err)
		}
		var decisions int
		var jobState string
		var maxAttempts int
		check(t, admin.QueryRow(ctx, "SELECT count(*) FROM app.mail_delivery_recovery WHERE delivery_id=$1", delAbort).Scan(&decisions))
		check(t, admin.QueryRow(ctx, "SELECT state::text, max_attempts FROM app.river_job WHERE args @> jsonb_build_object('delivery_id', $1::text)", delAbort).Scan(&jobState, &maxAttempts))
		if decisions != 0 || jobState != "discarded" || maxAttempts != 1 {
			t.Fatalf("pre-commit abort left partial state: decisions=%d state=%s max_attempts=%d", decisions, jobState, maxAttempts)
		}

		gate := cluster.Gate(t, "invitations_worker")
		gatePool, err := postgres.NewWorkerPool(ctx, "invitations", gate.Config)
		check(t, err)
		defer gatePool.Close()
		tracedCfg := gatePool.Config()
		tracedCfg.ConnConfig.Tracer = &commitTracer{onCommit: gate.Hold}
		tracedPool, err := pgxpool.NewWithConfig(ctx, tracedCfg)
		check(t, err)
		defer tracedPool.Close()

		doneErr := make(chan error, 1)
		go func() {
			_, runErr := mailrecover.Run(ctx, tracedPool, approval, handler)
			doneErr <- runErr
		}()
		gate.Wait(t)
		gate.Drop()
		if err := <-doneErr; !errors.Is(err, mailrecover.ErrOutcomeUnknown) {
			t.Fatalf("lost commit reply returned %v, want ErrOutcomeUnknown", err)
		}

		inspected, err := mailrecover.Inspect(ctx, workerPool, delAbort, handler)
		check(t, err)
		if inspected.JobState != "available" || inspected.JobMaxAttempts != 2 || len(inspected.Decisions) != 1 || inspected.Decisions[0].DecisionID != approval.ID {
			t.Fatalf("inspect after lost commit missed committed decision: %+v", inspected)
		}

		replayed, err := mailrecover.Run(ctx, workerPool, approval, handler)
		check(t, err)
		if !replayed.AlreadyApplied || replayed.JobMaxAttempts != 2 || replayed.OperatorRetries != 1 {
			t.Fatalf("same decision_id replay duplicated effect: %+v", replayed)
		}

		mutated := approval
		mutated.Reason = "different reason under same decision_id"
		if _, err := mailrecover.Run(ctx, workerPool, mutated, handler); !errors.Is(err, mailrecover.ErrConflict) {
			t.Fatalf("reused decision_id with different fields returned %v, want ErrConflict", err)
		}

		runUntil(t, `SELECT status='accepted' AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$1`, delAbort)
	})

	t.Run("concurrentOperatorsRunningWorkerAndLateConfirmation", func(t *testing.T) {
		_, delRace := createInvitation(t, "race-reissue@example.test")
		mailSrv.QueueFor(delRace, mailtest.Action{Status: 422, ErrorName: "validation_error"})
		runUntil(t, `SELECT status='failed_permanent' FROM app.mail_deliveries WHERE delivery_id=$1`, delRace)

		type raceOutcome struct {
			rep mailrecover.Report
			err error
		}
		start := make(chan struct{})
		results := make(chan raceOutcome, 2)
		for _, actor := range []string{"ops-a", "ops-b"} {
			go func(op string) {
				<-start
				rep, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
					ID: uuid.NewString(), DeliveryID: delRace, Action: mailrecover.ActionReissue,
					Actor: op, Reason: "concurrent reissue",
					DependentOutcome: "one replacement authorized",
					ExpectedStatus:   "failed_permanent", ExpectedAttempt: 1,
					ExpectedJobState: "cancelled", ExpectedJobAttempt: 1,
					ReissueSendBy: time.Now().UTC().Add(time.Hour),
				}, handler)
				results <- raceOutcome{rep: rep, err: err}
			}(actor)
		}
		close(start)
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
		check(t, admin.QueryRow(ctx, "SELECT count(*) FROM app.mail_delivery_recovery WHERE delivery_id=$1 AND action='reissue'", delRace).Scan(&reissueRows))
		if reissueRows != 1 {
			t.Fatalf("expected 1 reissue row, got %d", reissueRows)
		}
		runUntil(t, `SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1`, winnerRepl)

		_, delRunning := createInvitation(t, "running-worker@example.test")
		started := make(chan struct{})
		release := make(chan struct{})
		mailSrv.QueueFor(delRunning, mailtest.Action{Started: started, Block: release})
		runCtx, stopWorker := context.WithCancel(ctx)
		workerDone := make(chan error, 1)
		go func() { workerDone <- mailWorker.Run(runCtx, workerPool, workerClient, 2, 2*time.Second) }()
		<-started

		_, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delRunning, Action: mailrecover.ActionDispose,
			Actor: "ops-inv", Reason: "must not dispose while running",
			DependentOutcome: "blocked",
			ExpectedStatus:   "dispatching", ExpectedAttempt: 1,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1,
		}, handler)
		if !errors.Is(err, mailrecover.ErrRunning) {
			close(release)
			stopWorker()
			if wErr := <-workerDone; wErr != nil {
				t.Errorf("worker shutdown: %v", wErr)
			}
			t.Fatalf("dispose during running job returned %v, want ErrRunning", err)
		}
		close(release)
		for {
			var done bool
			check(t, admin.QueryRow(ctx, "SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1", delRunning).Scan(&done))
			if done {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		stopWorker()
		check(t, <-workerDone)

		_, delLate := createInvitation(t, "late-confirm@example.test")
		mailSrv.QueueFor(delLate, mailtest.Action{DropAfterAccept: true})
		runUntil(t, `SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$1`, delLate)
		storedLate, ok := mailSrv.ByKey(delLate)
		if !ok {
			t.Fatal("missing storedLate")
		}
		_, err = admin.Exec(ctx, "UPDATE app.mail_deliveries SET uncertain_since=now()-interval '23 hours' WHERE delivery_id=$1", delLate)
		check(t, err)
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('delivery_id', $1::text)", delLate)
		check(t, err)
		runUntil(t, `SELECT status='needs_reconciliation' FROM app.mail_deliveries WHERE delivery_id=$1`, delLate)

		reissuedLate, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delLate, Action: mailrecover.ActionReissue,
			Actor: "ops-inv", Reason: "owner accepted duplicate risk after expiry",
			DependentOutcome: "possible duplicate accepted",
			RiskAcknowledged: true,
			ExpectedStatus:   "needs_reconciliation", ExpectedAttempt: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ReissueSendBy: time.Now().UTC().Add(time.Hour),
		}, handler)
		check(t, err)
		if reissuedLate.ReplacementDeliveryID == "" {
			t.Fatal("missing replacement delivery ID")
		}

		lateRep, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delLate, Action: mailrecover.ActionConfirmAccepted,
			Actor: "ops-inv", Reason: "late provider evidence arrived after reissue",
			ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ProviderName: "resend", ProviderMessageID: storedLate.ID, RequireProviderCheck: true,
		}, handler)
		check(t, err)
		if lateRep.Status != "accepted" || !lateRep.DuplicateRisk || lateRep.UncertainSince == nil {
			t.Fatalf("unexpected late confirmation report: %+v", lateRep)
		}

		sameLate, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delLate, Action: mailrecover.ActionConfirmAccepted,
			Actor: "ops-inv", Reason: "duplicate confirmation same id",
			EvidenceRef:    "ticket-202",
			ExpectedStatus: "accepted", ExpectedAttempt: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ProviderName: "resend", ProviderMessageID: storedLate.ID,
		}, handler)
		check(t, err)
		if !sameLate.AlreadyApplied {
			t.Fatalf("expected AlreadyApplied on identical late confirm: %+v", sameLate)
		}

		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delLate, Action: mailrecover.ActionConfirmAccepted,
			Actor: "ops-inv", Reason: "conflicting provider id",
			EvidenceRef:    "ticket-203",
			ExpectedStatus: "accepted", ExpectedAttempt: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ProviderName: "resend", ProviderMessageID: "resend-other-id",
		}, handler)
		if !errors.Is(err, mailrecover.ErrConflict) {
			t.Fatalf("conflicting provider_message_id returned %v, want ErrConflict", err)
		}

		inspectedLate, err := mailrecover.Inspect(ctx, workerPool, delLate, handler)
		check(t, err)
		if !inspectedLate.DuplicateRisk {
			t.Fatalf("Inspect dropped DuplicateRisk on late-confirmed reissued delivery: %+v", inspectedLate)
		}
		runUntil(t, `SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1`, reissuedLate.ReplacementDeliveryID)
	})

	t.Run("dispatchingIdempotentRetryFencesZombieAndSettles", func(t *testing.T) {
		callsBefore := mailSrv.Calls()
		acceptedBefore := len(mailSrv.Accepted())

		_, delDisp := createInvitation(t, "dispatching-retry-idem@example.test")
		_, err := admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", delDisp)
		check(t, err)
		mailSrv.QueueFor(delDisp, mailtest.Action{DropAfterAccept: true})
		runUntil(t, `SELECT d.status='uncertain' AND j.state='discarded'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, delDisp)

		zombieAttempt := uuid.NewString()
		_, err = admin.Exec(ctx, `UPDATE app.mail_deliveries
			SET status='dispatching', active_attempt_id=$2, uncertain_since=NULL, last_attempted_at=clock_timestamp()
			WHERE delivery_id=$1`, delDisp, zombieAttempt)
		check(t, err)

		strictSettle := handler
		strictSettle.DispatchSettleWait = time.Minute
		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delDisp, Action: mailrecover.ActionRetryIdempotent,
			Actor: "ops-inv", Reason: "blocked while dispatch in flight",
			ExpectedStatus: "dispatching", ExpectedAttempt: 1,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
		}, strictSettle)
		if !errors.Is(err, mailrecover.ErrRunning) {
			t.Fatalf("retry_idempotent within settle wait returned %v, want ErrRunning", err)
		}

		_, err = admin.Exec(ctx, `UPDATE app.mail_deliveries SET last_attempted_at=now()-interval '5 minutes' WHERE delivery_id=$1`, delDisp)
		check(t, err)
		rep, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delDisp, Action: mailrecover.ActionRetryIdempotent,
			Actor: "ops-inv", Reason: "settled dispatching fenced before retry",
			ExpectedStatus: "dispatching", ExpectedAttempt: 1,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
		}, handler)
		check(t, err)
		if rep.Status != "uncertain" || rep.UncertainSince == nil || rep.JobState != "available" {
			t.Fatalf("retry_idempotent on dispatching did not fence row: %+v", rep)
		}
		var fenced bool
		check(t, admin.QueryRow(ctx, `SELECT status='uncertain' AND active_attempt_id IS NULL AND uncertain_since IS NOT NULL
			FROM app.mail_deliveries WHERE delivery_id=$1`, delDisp).Scan(&fenced))
		if !fenced {
			t.Fatal("dispatching row was not fenced before worker retry")
		}
		runUntil(t, `SELECT d.status='accepted' AND d.provider_replayed=true AND j.state='completed'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, delDisp)
		if mailSrv.Calls()-callsBefore != 2 || len(mailSrv.Accepted())-acceptedBefore != 1 {
			t.Fatalf("expected 2 POST calls and 1 accepted email, got calls=%d accepted=%d",
				mailSrv.Calls()-callsBefore, len(mailSrv.Accepted())-acceptedBefore)
		}
	})

	t.Run("cancelOpenJobsBudgetGuardsReissueGuardsAndSiblingConflict", func(t *testing.T) {
		_, delOpenDispose := createInvitation(t, "open-dispose@example.test")
		mailSrv.QueueFor(delOpenDispose,
			mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"},
			mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"},
		)
		runUntil(t, `SELECT d.status='retryable' AND j.state='retryable' AND j.attempt=2
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, delOpenDispose)

		_, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delOpenDispose, Action: mailrecover.ActionReissue,
			Actor: "ops-inv", Reason: "must refuse reissue before send_by",
			DependentOutcome: "blocked",
			ExpectedStatus:   "retryable", ExpectedAttempt: 2,
			ExpectedJobState: "retryable", ExpectedJobAttempt: 2,
			ReissueSendBy: time.Now().UTC().Add(time.Hour),
		}, handler)
		if !errors.Is(err, mailrecover.ErrIneligible) {
			t.Fatalf("reissue before send_by returned %v, want ErrIneligible", err)
		}

		disposedOpen, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delOpenDispose, Action: mailrecover.ActionDispose,
			Actor: "ops-inv", Reason: "cancel open retryable job",
			DependentOutcome: "no send required",
			ExpectedStatus:   "retryable", ExpectedAttempt: 2,
			ExpectedJobState: "retryable", ExpectedJobAttempt: 2,
		}, handler)
		check(t, err)
		if disposedOpen.Status != "cancelled" || disposedOpen.JobState != "cancelled" {
			t.Fatalf("dispose did not cancel open River job: %+v", disposedOpen)
		}

		_, delOpenConfirm := createInvitation(t, "open-confirm@example.test")
		mailSrv.QueueFor(delOpenConfirm,
			mailtest.Action{DropAfterAccept: true},
			mailtest.Action{Status: 503, ErrorName: "internal_server_error"},
		)
		runUntil(t, `SELECT d.status='uncertain' AND j.state='retryable' AND j.attempt=2
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, delOpenConfirm)
		storedOpen, ok := mailSrv.ByKey(delOpenConfirm)
		if !ok {
			t.Fatal("missing storedOpen")
		}
		confirmedOpen, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delOpenConfirm, Action: mailrecover.ActionConfirmAccepted,
			Actor: "ops-inv", Reason: "confirm while River job still retryable",
			ExpectedStatus: "uncertain", ExpectedAttempt: 2,
			ExpectedJobState: "retryable", ExpectedJobAttempt: 2,
			ProviderName: "resend", ProviderMessageID: storedOpen.ID, RequireProviderCheck: true,
		}, handler)
		check(t, err)
		if confirmedOpen.Status != "accepted" || confirmedOpen.JobState != "cancelled" {
			t.Fatalf("confirm_accepted did not cancel open River job: %+v", confirmedOpen)
		}

		_, delBudget := createInvitation(t, "budget-cap@example.test")
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", delBudget)
		check(t, err)
		mailSrv.QueueFor(delBudget,
			mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"},
			mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"},
		)
		runUntil(t, `SELECT d.status='retryable' AND j.state='discarded'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, delBudget)
		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delBudget, Action: mailrecover.ActionRetry,
			Actor: "ops-inv", Reason: "first budget slot",
			ExpectedStatus: "retryable", ExpectedAttempt: 1,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
		}, handler)
		check(t, err)
		runUntil(t, `SELECT d.status='retryable' AND j.state='discarded' AND j.attempt=2
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, delBudget)
		for _, stale := range []mailrecover.Approval{
			{
				ID: uuid.NewString(), DeliveryID: delBudget, Action: mailrecover.ActionRetry,
				Actor: "ops-inv", Reason: "stale expected status",
				ExpectedStatus: "pending", ExpectedAttempt: 2,
				ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 2,
			},
			{
				ID: uuid.NewString(), DeliveryID: delBudget, Action: mailrecover.ActionRetry,
				Actor: "ops-inv", Reason: "stale expected attempt",
				ExpectedStatus: "retryable", ExpectedAttempt: 1,
				ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 2,
			},
			{
				ID: uuid.NewString(), DeliveryID: delBudget, Action: mailrecover.ActionRetry,
				Actor: "ops-inv", Reason: "stale expected job state",
				ExpectedStatus: "retryable", ExpectedAttempt: 2,
				ExpectedJobState: "retryable", ExpectedJobAttempt: 2, Budget: 2,
			},
			{
				ID: uuid.NewString(), DeliveryID: delBudget, Action: mailrecover.ActionRetry,
				Actor: "ops-inv", Reason: "stale expected job attempt",
				ExpectedStatus: "retryable", ExpectedAttempt: 2,
				ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 2,
			},
		} {
			if _, err := mailrecover.Run(ctx, workerPool, stale, handler); !errors.Is(err, mailrecover.ErrIneligible) {
				t.Fatalf("stale snapshot %q returned %v, want ErrIneligible", stale.Reason, err)
			}
		}
		var budgetDecisions int
		check(t, admin.QueryRow(ctx, "SELECT count(*) FROM app.mail_delivery_recovery WHERE delivery_id=$1", delBudget).Scan(&budgetDecisions))
		if budgetDecisions != 1 {
			t.Fatalf("stale snapshot mutated recovery decisions: got %d, want 1", budgetDecisions)
		}

		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delBudget, Action: mailrecover.ActionRetry,
			Actor: "ops-inv", Reason: "budget exhausted",
			ExpectedStatus: "retryable", ExpectedAttempt: 2,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 1,
		}, handler)
		if !errors.Is(err, mailrecover.ErrIneligible) {
			t.Fatalf("retry beyond budget returned %v, want ErrIneligible", err)
		}

		_, delExpiredRetry := createInvitation(t, "expired-retry@example.test")
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", delExpiredRetry)
		check(t, err)
		mailSrv.QueueFor(delExpiredRetry, mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"})
		runUntil(t, `SELECT d.status='retryable' AND j.state='discarded'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, delExpiredRetry)
		_, err = admin.Exec(ctx, "UPDATE app.mail_deliveries SET send_by=clock_timestamp() - interval '1 minute' WHERE delivery_id=$1", delExpiredRetry)
		check(t, err)
		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delExpiredRetry, Action: mailrecover.ActionRetry,
			Actor: "ops-inv", Reason: "must refuse retry after send_by",
			ExpectedStatus: "retryable", ExpectedAttempt: 1,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
		}, handler)
		if !errors.Is(err, mailrecover.ErrIneligible) {
			t.Fatalf("retry after send_by returned %v, want ErrIneligible", err)
		}

		_, err = admin.Exec(ctx, `INSERT INTO app.river_job (kind, queue, args, max_attempts)
			VALUES ('mail_send_v1', 'mail', jsonb_build_object('delivery_id', $1::text), 1)`, delBudget)
		check(t, err)
		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delBudget, Action: mailrecover.ActionRetry,
			Actor: "ops-inv", Reason: "sibling job active",
			ExpectedStatus: "retryable", ExpectedAttempt: 2,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 2,
		}, handler)
		if !errors.Is(err, mailrecover.ErrConflict) {
			t.Fatalf("retry with sibling available job returned %v, want ErrConflict", err)
		}
		_, err = admin.Exec(ctx, `UPDATE app.river_job SET state='cancelled', finalized_at=clock_timestamp()
			WHERE args @> jsonb_build_object('delivery_id', $1::text) AND state='available'`, delBudget)
		check(t, err)

		_, delReissueGuard := createInvitation(t, "reissue-guards@example.test")
		mailSrv.QueueFor(delReissueGuard, mailtest.Action{Status: 422, ErrorName: "validation_error"})
		runUntil(t, `SELECT status='failed_permanent' FROM app.mail_deliveries WHERE delivery_id=$1`, delReissueGuard)
		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delReissueGuard, Action: mailrecover.ActionReissue,
			Actor: "ops-inv", Reason: "past send_by rejected",
			DependentOutcome: "blocked",
			ExpectedStatus:   "failed_permanent", ExpectedAttempt: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 1,
			ReissueSendBy: time.Now().UTC().Add(-time.Minute),
		}, handler)
		if !errors.Is(err, mailrecover.ErrIneligible) {
			t.Fatalf("reissue with past send_by returned %v, want ErrIneligible", err)
		}
		_, err = admin.Exec(ctx, "UPDATE app.mail_deliveries SET template_version=2 WHERE delivery_id=$1", delReissueGuard)
		check(t, err)
		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delReissueGuard, Action: mailrecover.ActionReissue,
			Actor: "ops-inv", Reason: "template downgrade rejected",
			DependentOutcome: "blocked",
			ExpectedStatus:   "failed_permanent", ExpectedAttempt: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 1,
			ReissueTemplateVer: 1,
			ReissueSendBy:      time.Now().UTC().Add(time.Hour),
		}, handler)
		if !errors.Is(err, mailrecover.ErrIneligible) {
			t.Fatalf("reissue template downgrade returned %v, want ErrIneligible", err)
		}
	})

	t.Run("offlineIdempotentReplayAndDecisionIDConflictForReissueAndConfirm", func(t *testing.T) {
		_, delReplay := createInvitation(t, "offline-replay@example.test")
		mailSrv.QueueFor(delReplay, mailtest.Action{DropAfterAccept: true})
		runUntil(t, `SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$1`, delReplay)
		storedReplay, ok := mailSrv.ByKey(delReplay)
		if !ok {
			t.Fatal("missing storedReplay")
		}
		_, err := admin.Exec(ctx, "UPDATE app.mail_deliveries SET uncertain_since=now()-interval '23 hours' WHERE delivery_id=$1", delReplay)
		check(t, err)
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('delivery_id', $1::text)", delReplay)
		check(t, err)
		runUntil(t, `SELECT status='needs_reconciliation' FROM app.mail_deliveries WHERE delivery_id=$1`, delReplay)

		reissueSendBy := time.Now().UTC().Add(2 * time.Hour).Truncate(time.Microsecond)
		reissueApp := mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delReplay, Action: mailrecover.ActionReissue,
			Actor: "ops-inv", Reason: "reissue with commit drop",
			DependentOutcome: "owner accepted duplicate risk",
			RiskAcknowledged: true,
			ExpectedStatus:   "needs_reconciliation", ExpectedAttempt: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ReissueSendBy: reissueSendBy,
		}
		gate1 := cluster.Gate(t, "invitations_worker")
		gp1, err := postgres.NewWorkerPool(ctx, "invitations", gate1.Config)
		check(t, err)
		defer gp1.Close()
		tc1 := gp1.Config()
		tc1.ConnConfig.Tracer = &commitTracer{onCommit: gate1.Hold}
		tp1, err := pgxpool.NewWithConfig(ctx, tc1)
		check(t, err)
		defer tp1.Close()
		done1 := make(chan error, 1)
		go func() {
			_, runErr := mailrecover.Run(ctx, tp1, reissueApp, handler)
			done1 <- runErr
		}()
		gate1.Wait(t)
		gate1.Drop()
		if err := <-done1; !errors.Is(err, mailrecover.ErrOutcomeUnknown) {
			t.Fatalf("reissue lost commit returned %v, want ErrOutcomeUnknown", err)
		}

		reissueRep, err := mailrecover.Run(ctx, workerPool, reissueApp, handler)
		check(t, err)
		if !reissueRep.AlreadyApplied || reissueRep.ReplacementDeliveryID == "" {
			t.Fatalf("reissue replay failed: %+v", reissueRep)
		}

		diffSendBy := reissueApp
		diffSendBy.ReissueSendBy = reissueSendBy.Add(time.Hour)
		if _, err := mailrecover.Run(ctx, workerPool, diffSendBy, handler); !errors.Is(err, mailrecover.ErrConflict) {
			t.Fatalf("reissue replay with different send_by returned %v, want ErrConflict", err)
		}
		diffVer := reissueApp
		diffVer.ReissueTemplateVer = 2
		if _, err := mailrecover.Run(ctx, workerPool, diffVer, handler); !errors.Is(err, mailrecover.ErrConflict) {
			t.Fatalf("reissue replay with different template version returned %v, want ErrConflict", err)
		}
		diffDel := reissueApp
		diffDel.DeliveryID = uuid.NewString()
		if _, err := mailrecover.Run(ctx, workerPool, diffDel, handler); !errors.Is(err, mailrecover.ErrConflict) {
			t.Fatalf("reused decision_id with nonexistent delivery returned %v, want ErrConflict", err)
		}
		for _, mutatedExpected := range []func(*mailrecover.Approval){
			func(a *mailrecover.Approval) { a.ExpectedStatus = "uncertain" },
			func(a *mailrecover.Approval) { a.ExpectedAttempt = 2 },
			func(a *mailrecover.Approval) { a.ExpectedJobState = "discarded" },
			func(a *mailrecover.Approval) { a.ExpectedJobAttempt = 1 },
		} {
			bad := reissueApp
			mutatedExpected(&bad)
			if _, err := mailrecover.Run(ctx, workerPool, bad, handler); !errors.Is(err, mailrecover.ErrConflict) {
				t.Fatalf("reused decision_id with mutated expected snapshot returned %v, want ErrConflict", err)
			}
		}

		confirmApp := mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delReplay, Action: mailrecover.ActionConfirmAccepted,
			Actor: "ops-inv", Reason: "late confirm with commit drop",
			EvidenceRef:    "ticket-999",
			ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ProviderName: "resend", ProviderMessageID: storedReplay.ID, RequireProviderCheck: true,
		}
		canceledCtx, cancelNow := context.WithCancel(ctx)
		cancelNow()
		noVerifyHandler := handler
		noVerifyHandler.Verify = func(context.Context, string, string) (mailrecover.VerifiedMessage, error) {
			t.Fatal("Verify must not be called when DB precheck fails or ctx is canceled")
			return mailrecover.VerifiedMessage{}, nil
		}
		if _, err := mailrecover.Run(canceledCtx, workerPool, confirmApp, noVerifyHandler); !errors.Is(err, mailrecover.ErrUnavailable) {
			t.Fatalf("canceled ctx before Verify returned %v, want ErrUnavailable", err)
		}

		gate2 := cluster.Gate(t, "invitations_worker")
		gp2, err := postgres.NewWorkerPool(ctx, "invitations", gate2.Config)
		check(t, err)
		defer gp2.Close()
		tc2 := gp2.Config()
		tc2.ConnConfig.Tracer = &commitTracer{onCommit: gate2.Hold}
		tp2, err := pgxpool.NewWithConfig(ctx, tc2)
		check(t, err)
		defer tp2.Close()
		done2 := make(chan error, 1)
		go func() {
			_, runErr := mailrecover.Run(ctx, tp2, confirmApp, handler)
			done2 <- runErr
		}()
		gate2.Wait(t)
		gate2.Drop()
		if err := <-done2; !errors.Is(err, mailrecover.ErrOutcomeUnknown) {
			t.Fatalf("confirm_accepted lost commit returned %v, want ErrOutcomeUnknown", err)
		}

		offlineHandler := handler
		offlineHandler.Verify = func(context.Context, string, string) (mailrecover.VerifiedMessage, error) {
			t.Fatal("Verify must not be called when replaying an already committed decision_id")
			return mailrecover.VerifiedMessage{}, nil
		}
		confirmRep, err := mailrecover.Run(ctx, workerPool, confirmApp, offlineHandler)
		check(t, err)
		if !confirmRep.AlreadyApplied || !confirmRep.DuplicateRisk || confirmRep.Status != "accepted" {
			t.Fatalf("offline confirm_accepted replay failed: %+v", confirmRep)
		}

		wrongMsgID := confirmApp
		wrongMsgID.ProviderMessageID = "bogus-msg-id"
		if _, err := mailrecover.Run(ctx, workerPool, wrongMsgID, offlineHandler); !errors.Is(err, mailrecover.ErrConflict) {
			t.Fatalf("reused confirm decision_id with different msg id returned %v, want ErrConflict", err)
		}
		flippedMode := confirmApp
		flippedMode.RequireProviderCheck = false
		if _, err := mailrecover.Run(ctx, workerPool, flippedMode, offlineHandler); !errors.Is(err, mailrecover.ErrConflict) {
			t.Fatalf("reused confirm decision_id with flipped verification mode returned %v, want ErrConflict", err)
		}
		runUntil(t, `SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1`, reissueRep.ReplacementDeliveryID)
	})

	t.Run("decisionHistoryDistinctFieldsAndTemplateVersions", func(t *testing.T) {
		_, delID := createInvitation(t, "history-fields@example.test")
		emptyRep, err := mailrecover.Inspect(ctx, workerPool, delID, handler)
		check(t, err)
		if emptyRep.Decisions != nil || emptyRep.OperatorRetries != 0 || emptyRep.ReplacementDeliveryID != "" {
			t.Fatalf("expected empty decision history, got %+v", emptyRep)
		}

		_, err = admin.Exec(ctx, "UPDATE app.mail_deliveries SET status='retryable', attempt_count=0 WHERE delivery_id=$1", delID)
		check(t, err)
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='discarded', attempt=10, finalized_at=now() WHERE args @> jsonb_build_object('delivery_id', $1::text)", delID)
		check(t, err)

		retryApp := mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delID, Action: mailrecover.ActionRetry,
			Actor: "ops-alpha", Reason: "contact restored after bounce",
			ExpectedStatus: "retryable", ExpectedAttempt: 0,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 10, Budget: 1,
		}
		retryRep, err := mailrecover.Run(ctx, workerPool, retryApp, handler)
		check(t, err)
		if retryRep.OperatorRetries != 1 || len(retryRep.Decisions) != 1 ||
			retryRep.Decisions[0].DecisionID != retryApp.ID ||
			retryRep.Decisions[0].Actor != retryApp.Actor ||
			retryRep.Decisions[0].Reason != retryApp.Reason ||
			retryRep.Decisions[0].ReplacementDeliveryID != "" {
			t.Fatalf("unexpected first decision report: %+v", retryRep)
		}
		retryReplay, err := mailrecover.Run(ctx, workerPool, retryApp, handler)
		check(t, err)
		if !retryReplay.AlreadyApplied || retryReplay.OperatorRetries != 1 || len(retryReplay.Decisions) != 1 {
			t.Fatalf("unexpected retry replay report: %+v", retryReplay)
		}
		swappedRetry := retryApp
		swappedRetry.Actor, swappedRetry.Reason = retryApp.Reason, retryApp.Actor
		if _, err := mailrecover.Run(ctx, workerPool, swappedRetry, handler); !errors.Is(err, mailrecover.ErrConflict) {
			t.Fatalf("swapped actor/reason on retry replay returned %v, want ErrConflict", err)
		}

		mailSrv.QueueFor(delID, mailtest.Action{Status: 422, ErrorName: "validation_error"})
		runUntil(t, `SELECT status='failed_permanent' AND attempt_count=1 FROM app.mail_deliveries WHERE delivery_id=$1`, delID)

		v2Handler := handler
		v2Handler.Prepare = func(pctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
			if d.TemplateVersion == 2 {
				d.TemplateVersion = 1
			}
			return prepare.Prepare(pctx, tx, d)
		}
		reissueApp := mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delID, Action: mailrecover.ActionReissue,
			Actor: "ops-beta", Reason: "upgrade template version on reissue",
			DependentOutcome: "single replacement email authorized",
			ExpectedStatus:   "failed_permanent", ExpectedAttempt: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 11,
			ReissueTemplateVer: 2,
			ReissueSendBy:      time.Now().UTC().Add(2 * time.Hour).Truncate(time.Microsecond),
		}
		reissueRep, err := mailrecover.Run(ctx, workerPool, reissueApp, v2Handler)
		check(t, err)
		if reissueRep.ReplacementDeliveryID == "" || reissueRep.OperatorRetries != 1 || len(reissueRep.Decisions) != 2 {
			t.Fatalf("unexpected upgraded reissue report: %+v", reissueRep)
		}
		var origVer, replVer int64
		check(t, admin.QueryRow(ctx, "SELECT template_version FROM app.mail_deliveries WHERE delivery_id=$1", delID).Scan(&origVer))
		check(t, admin.QueryRow(ctx, "SELECT template_version FROM app.mail_deliveries WHERE delivery_id=$1", reissueRep.ReplacementDeliveryID).Scan(&replVer))
		if origVer != 1 || replVer != 2 {
			t.Fatalf("template versions orig=%d repl=%d, want 1 and 2", origVer, replVer)
		}

		inspected, err := mailrecover.Inspect(ctx, workerPool, delID, v2Handler)
		check(t, err)
		if len(inspected.Decisions) != 2 || inspected.OperatorRetries != 1 || inspected.ReplacementDeliveryID != reissueRep.ReplacementDeliveryID {
			t.Fatalf("unexpected multi-decision inspect report: %+v", inspected)
		}
		if inspected.Decisions[0].DecisionID != retryApp.ID || inspected.Decisions[0].Actor != "ops-alpha" || inspected.Decisions[0].Reason != "contact restored after bounce" ||
			inspected.Decisions[1].DecisionID != reissueApp.ID || inspected.Decisions[1].Actor != "ops-beta" || inspected.Decisions[1].Reason != "upgrade template version on reissue" ||
			inspected.Decisions[1].ReplacementDeliveryID != reissueRep.ReplacementDeliveryID {
			t.Fatalf("decision history fields or order mismatch: %+v", inspected.Decisions)
		}

		reissueReplay, err := mailrecover.Run(ctx, workerPool, reissueApp, v2Handler)
		check(t, err)
		if !reissueReplay.AlreadyApplied || reissueReplay.ReplacementDeliveryID != reissueRep.ReplacementDeliveryID || len(reissueReplay.Decisions) != 2 {
			t.Fatalf("unexpected upgraded reissue replay report: %+v", reissueReplay)
		}

		defaultVerReplay := reissueApp
		defaultVerReplay.ReissueTemplateVer = 0
		if _, err := mailrecover.Run(ctx, workerPool, defaultVerReplay, v2Handler); !errors.Is(err, mailrecover.ErrConflict) {
			t.Fatalf("reissue replay with default template version returned %v, want ErrConflict", err)
		}
		origVerReplay := reissueApp
		origVerReplay.ReissueTemplateVer = 1
		if _, err := mailrecover.Run(ctx, workerPool, origVerReplay, v2Handler); !errors.Is(err, mailrecover.ErrConflict) {
			t.Fatalf("reissue replay with original template version returned %v, want ErrConflict", err)
		}
		swappedReissue := reissueApp
		swappedReissue.Actor, swappedReissue.Reason = reissueApp.Reason, reissueApp.Actor
		if _, err := mailrecover.Run(ctx, workerPool, swappedReissue, v2Handler); !errors.Is(err, mailrecover.ErrConflict) {
			t.Fatalf("swapped actor/reason on reissue replay returned %v, want ErrConflict", err)
		}
	})

	t.Run("providerErrorRedactionInterruptAndRemoteOnlyInspect", func(t *testing.T) {
		const providerMarker = "private-mail-provider-response-marker"
		invID, delID := createInvitation(t, "provider-marker@example.test")
		mailSrv.QueueFor(delID, mailtest.Action{DropAfterAccept: true})
		runUntil(t, `SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$1`, delID)
		stored, ok := mailSrv.ByKey(delID)
		if !ok {
			t.Fatal("missing stored email")
		}
		_, err := admin.Exec(ctx, "UPDATE app.mail_deliveries SET uncertain_since=now()-interval '23 hours' WHERE delivery_id=$1", delID)
		check(t, err)
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('delivery_id', $1::text)", delID)
		check(t, err)
		runUntil(t, `SELECT d.status='needs_reconciliation' AND j.state='cancelled'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, delID)

		remoteCalls := 0
		remoteInspected, err := mailrecover.Inspect(ctx, workerPool, delID, mailrecover.Handler{
			PrepareRemote: func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
				remoteCalls++
				return mailworker.Prepared{}, errors.New("should not invoke PrepareRemote during Inspect")
			},
			Transport: workerClient,
		})
		check(t, err)
		if remoteCalls != 0 || remoteInspected.Status != "needs_reconciliation" || remoteInspected.Eligible != nil {
			t.Fatalf("remote-only Inspect called PrepareRemote=%d or returned unexpected report: %+v", remoteCalls, remoteInspected)
		}

		binDir := t.TempDir()
		recoverBin := filepath.Join(binDir, "mail-recover")
		build := exec.CommandContext(ctx, "go", "build", "-o", recoverBin, "../jobs/cmd/mail-recover")
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("build invitations mail-recover: %v\n%s", err, out)
		}

		failProvider := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"name":"application_error","message":"` + providerMarker + `"}`))
		}))
		defer failProvider.Close()
		failCAPath := filepath.Join(binDir, "fail_ca.crt")
		check(t, os.WriteFile(failCAPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: failProvider.Certificate().Raw}), 0o600))
		failKeyPath := filepath.Join(binDir, "fail_key")
		check(t, os.WriteFile(failKeyPath, []byte("op-secret-"+providerMarker+"\n"), 0o600))

		confirmApp := mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delID, Action: mailrecover.ActionConfirmAccepted,
			Actor: "ops-inv", Reason: "verify against failing provider",
			ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ProviderName: "resend", ProviderMessageID: stored.ID, RequireProviderCheck: true,
		}
		approvalPath := filepath.Join(binDir, "approval.json")
		approvalBytes, err := json.Marshal(confirmApp)
		check(t, err)
		check(t, os.WriteFile(approvalPath, approvalBytes, 0o600))

		badProvCfgPath := filepath.Join(binDir, "bad-provider.json")
		badProvCfgBytes, err := json.Marshal(map[string]any{
			"Postgres":     workerCfg,
			"Operator":     "ops-inv",
			"ApprovalFile": approvalPath,
			"OperatorMail": map[string]any{
				"BaseURL":    failProvider.URL,
				"AccountID":  mailSrv.AccountID,
				"APIKeyFile": failKeyPath,
				"CAFile":     failCAPath,
				"From":       "Invitations <no-reply@example.test>",
			},
		})
		check(t, err)
		check(t, os.WriteFile(badProvCfgPath, badProvCfgBytes, 0o600))

		var stdout, stderr bytes.Buffer
		cmd := exec.CommandContext(ctx, recoverBin, "-f", badProvCfgPath)
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		runErr := cmd.Run()
		if runErr == nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 1 || stdout.Len() != 0 ||
			strings.TrimSpace(stderr.String()) != mailrecover.ErrUnavailable.Error() ||
			strings.Contains(stderr.String(), providerMarker) {
			t.Fatalf("failing provider binary: err=%v stdout=%q stderr=%q", runErr, stdout.String(), stderr.String())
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
		blockCAPath := filepath.Join(binDir, "block_ca.crt")
		check(t, os.WriteFile(blockCAPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: blockingProvider.Certificate().Raw}), 0o600))
		blockCfgPath := filepath.Join(binDir, "block-provider.json")
		blockCfgBytes, err := json.Marshal(map[string]any{
			"Postgres":     workerCfg,
			"Operator":     "ops-inv",
			"ApprovalFile": approvalPath,
			"OperatorMail": map[string]any{
				"BaseURL":    blockingProvider.URL,
				"AccountID":  mailSrv.AccountID,
				"APIKeyFile": failKeyPath,
				"CAFile":     blockCAPath,
				"From":       "Invitations <no-reply@example.test>",
			},
		})
		check(t, err)
		check(t, os.WriteFile(blockCfgPath, blockCfgBytes, 0o600))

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
			t.Fatalf("mail-recover did not reach blocking provider; stderr=%q", stderr.String())
		}
		check(t, intCmd.Process.Signal(syscall.SIGTERM))
		intErr := intCmd.Wait()
		if intErr == nil || intCmd.ProcessState == nil || intCmd.ProcessState.ExitCode() != 1 || stdout.Len() != 0 ||
			strings.TrimSpace(stderr.String()) != mailrecover.ErrUnavailable.Error() ||
			strings.Contains(stderr.String(), "Got signal") || strings.Contains(stderr.String(), "shutting down...") {
			t.Fatalf("interrupted mail-recover: err=%v stdout=%q stderr=%q", intErr, stdout.String(), stderr.String())
		}
		var decisionsAfterInterrupt int
		check(t, admin.QueryRow(ctx, "SELECT count(*) FROM app.mail_delivery_recovery WHERE delivery_id=$1", delID).Scan(&decisionsAfterInterrupt))
		if decisionsAfterInterrupt != 0 {
			t.Fatalf("interrupted recovery persisted %d decisions", decisionsAfterInterrupt)
		}

		okCfgPath := filepath.Join(binDir, "ok.json")
		okCfgBytes, err := json.Marshal(map[string]any{
			"Postgres":     workerCfg,
			"Operator":     "ops-inv",
			"ApprovalFile": approvalPath,
			"OperatorMail": mailSrv.OperatorConfig("Invitations <no-reply@example.test>"),
		})
		check(t, err)
		check(t, os.WriteFile(okCfgPath, okCfgBytes, 0o600))

		stdout.Reset()
		stderr.Reset()
		okCmd := exec.CommandContext(ctx, recoverBin, "-f", okCfgPath)
		okCmd.Stdout, okCmd.Stderr = &stdout, &stderr
		check(t, okCmd.Run())
		if stderr.Len() != 0 {
			t.Fatalf("successful mail-recover emitted unexpected stderr: %q", stderr.String())
		}
		var okRep mailrecover.Report
		check(t, json.Unmarshal(stdout.Bytes(), &okRep))
		if okRep.Status != "accepted" || okRep.AlreadyApplied || okRep.ProviderMessageID != stored.ID {
			t.Fatalf("unexpected separate completion report: %+v", okRep)
		}

		t.Run("interruptDuringInspection", func(t *testing.T) {
			inspect, err := json.Marshal(mailrecover.Approval{
				ID: uuid.NewString(), DeliveryID: delID, Action: mailrecover.ActionInspect,
				Actor: "ops-inv", Reason: "check confirmed delivery",
			})
			check(t, err)
			check(t, os.WriteFile(approvalPath, inspect, 0o600))

			holder, err := admin.Begin(ctx)
			check(t, err)
			defer func() { check(t, holder.Rollback(ctx)) }()
			_, err = holder.Exec(ctx, "SELECT id FROM app.invitations WHERE id=$1 FOR UPDATE", invID)
			check(t, err)

			report, err := mailrecover.Inspect(ctx, workerPool, delID, handler)
			check(t, err)
			if report.Status != "accepted" || report.EligibilityReason != "mail_unavailable" {
				t.Fatalf("source lock timeout: status=%q reason=%q", report.Status, report.EligibilityReason)
			}

			var out, diag bytes.Buffer
			cmd := exec.CommandContext(ctx, recoverBin, "-f", okCfgPath)
			cmd.Stdout, cmd.Stderr = &out, &diag
			check(t, cmd.Start())
			defer func() {
				if cmd.ProcessState == nil {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			}()
			pgtest.AwaitSQL(t, admin, 5*time.Second, time.Millisecond,
				`SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))`)
			check(t, cmd.Process.Signal(syscall.SIGTERM))
			if err := cmd.Wait(); err == nil || cmd.ProcessState.ExitCode() != 1 || out.Len() != 0 ||
				strings.TrimSpace(diag.String()) != mailrecover.ErrUnavailable.Error() {
				t.Fatalf("interrupted inspect: err=%v stdout bytes=%d stderr=%q", err, out.Len(), diag.String())
			}
		})
	})

	t.Run("remoteSourceDriftConflictVsUnavailable", func(t *testing.T) {
		const email = "remote-drift@example.test"
		_, delID := createInvitation(t, email)
		_, err := admin.Exec(ctx, "UPDATE app.mail_deliveries SET status='retryable', attempt_count=0 WHERE delivery_id=$1", delID)
		check(t, err)
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='discarded', attempt=1, max_attempts=1, finalized_at=now() WHERE args @> jsonb_build_object('delivery_id', $1::text)", delID)
		check(t, err)

		retryApp := mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delID, Action: mailrecover.ActionRetry,
			Actor: "ops-inv", Reason: "retry after remote source recovery",
			ExpectedStatus: "retryable", ExpectedAttempt: 0,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
		}

		driftHandler := mailrecover.Handler{
			PrepareRemote: func(rctx context.Context, d mailworker.Delivery) (mailworker.Prepared, error) {
				if _, execErr := admin.Exec(rctx, "UPDATE app.mail_deliveries SET send_by = send_by + interval '5 minutes' WHERE delivery_id=$1", delID); execErr != nil {
					return mailworker.Prepared{}, execErr
				}
				return prepare.Render(d, email)
			},
		}
		if _, err := mailrecover.Run(ctx, workerPool, retryApp, driftHandler); !errors.Is(err, mailrecover.ErrConflict) {
			t.Fatalf("delivery drift after remote prepare got %v, want ErrConflict", err)
		}

		outageApp := retryApp
		outageApp.ID = uuid.NewString()
		outageHandler := mailrecover.Handler{
			PrepareRemote: func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
				return mailworker.Prepared{}, errors.New("remote source rpc unavailable")
			},
		}
		if _, err := mailrecover.Run(ctx, workerPool, outageApp, outageHandler); !errors.Is(err, mailrecover.ErrUnavailable) {
			t.Fatalf("remote prepare outage got %v, want ErrUnavailable", err)
		}

		var decisionCount int
		var jobState string
		check(t, admin.QueryRow(ctx, "SELECT count(*) FROM app.mail_delivery_recovery WHERE delivery_id=$1", delID).Scan(&decisionCount))
		check(t, admin.QueryRow(ctx, "SELECT state::text FROM app.river_job WHERE args @> jsonb_build_object('delivery_id', $1::text)", delID).Scan(&jobState))
		if decisionCount != 0 || jobState != "discarded" {
			t.Fatalf("failed remote recovery mutated state: decisions=%d jobState=%q", decisionCount, jobState)
		}
	})
}

func mailworkerRequest(deliveryID, to string) (req mailworker.ProviderRequest) {
	return mailworker.ProviderRequest{
		IdempotencyKey: deliveryID,
		To:             to,
		Subject:        "Check restricted key",
		Text:           "plain",
		HTML:           "<p>html</p>",
		ReferenceID:    deliveryID,
		TemplateTag:    "invitation_v1",
	}
}
