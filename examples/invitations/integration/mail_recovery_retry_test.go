//go:build integration

package integration_test

import (
	"context"
	"errors"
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
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestInvitationMailRecoveryRiverRetry(t *testing.T) {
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
	workerPool, err := postgres.NewWorkerPool(ctx, "invitations", cluster.Config("invitations_worker"))
	check(t, err)
	defer workerPool.Close()

	enqueue, err := producer.New()
	check(t, err)
	mailSrv := mailtest.Start(t)
	workerClient, err := resend.New(mailSrv.Config("Invitations <no-reply@example.test>"))
	check(t, err)
	opClient, err := resend.New(mailSrv.OperatorConfig("Invitations <no-reply@example.test>"))
	check(t, err)

	mailWorker := resendworker.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}

	createInvitation := func(tb *testing.T, email string) string {
		tb.Helper()
		invID := uuid.New().String()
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
		return deliveryID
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
		pgtest.AwaitSQL(tb, admin, 20*time.Second, 20*time.Millisecond, cond, args...)
	}

	handler := mailrecover.Handler{
		Prepare:            prepare.Prepare,
		Transport:          workerClient,
		Verify:             resendcmd.NewVerifier(opClient),
		CheckAccess:        prepare.CheckSourceAccess,
		DispatchSettleWait: 10 * time.Millisecond,
	}

	decisionCount := func(tb *testing.T, deliveryID string) int {
		tb.Helper()
		var n int
		check(tb, admin.QueryRow(ctx, "SELECT count(*) FROM app.mail_delivery_recovery WHERE delivery_id=$1", deliveryID).Scan(&n))
		return n
	}

	t.Run("missingJobAndMismatchedKindOrQueue", func(t *testing.T) {
		for _, mode := range []string{"missing", "wrong_kind", "wrong_queue"} {
			t.Run(mode, func(t *testing.T) {
				delID := createInvitation(t, mode+"@example.test")
				_, err := admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", delID)
				check(t, err)
				mailSrv.QueueFor(delID, mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"})
				runUntil(t, `SELECT d.status='retryable' AND j.state='discarded'
					FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
					WHERE d.delivery_id=$1`, delID)

				var jobID int64
				check(t, admin.QueryRow(ctx, "SELECT id FROM app.river_job WHERE args @> jsonb_build_object('delivery_id', $1::text)", delID).Scan(&jobID))
				switch mode {
				case "missing":
					_, err = admin.Exec(ctx, "DELETE FROM app.river_job WHERE id=$1", jobID)
				case "wrong_kind":
					_, err = admin.Exec(ctx, "UPDATE app.river_job SET kind='foreign_mail_v1' WHERE id=$1", jobID)
				case "wrong_queue":
					_, err = admin.Exec(ctx, "UPDATE app.river_job SET queue='foreign_queue' WHERE id=$1", jobID)
				}
				check(t, err)

				callsBefore := mailSrv.Calls()
				_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
					ID: uuid.New().String(), DeliveryID: delID, Action: mailrecover.ActionRetry,
					Actor: "ops-inv", Reason: "must fail on " + mode,
					ExpectedStatus: "retryable", ExpectedAttempt: 1,
					ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
				}, handler)
				if !errors.Is(err, mailrecover.ErrIneligible) {
					t.Fatalf("%s returned %v, want ErrIneligible", mode, err)
				}
				if decisionCount(t, delID) != 0 || mailSrv.Calls() != callsBefore {
					t.Fatalf("%s mutated audit or provider: decisions=%d calls=%d", mode, decisionCount(t, delID), mailSrv.Calls()-callsBefore)
				}
				if mode != "missing" {
					var unchanged bool
					check(t, admin.QueryRow(ctx, `SELECT state='discarded' AND attempt=1 AND max_attempts=1 AND finalized_at IS NOT NULL
						FROM app.river_job WHERE id=$1`, jobID).Scan(&unchanged))
					if !unchanged {
						t.Fatalf("%s mutated river_job", mode)
					}
					_, err = admin.Exec(ctx, "DELETE FROM app.river_job WHERE id=$1", jobID)
					check(t, err)
				}
			})
		}
	})

	t.Run("runningStaleAttemptAndExceededMaxAttempts", func(t *testing.T) {
		delRun := createInvitation(t, "running-retry@example.test")
		started := make(chan struct{})
		release := make(chan struct{})
		mailSrv.QueueFor(delRun, mailtest.Action{Started: started, Block: release})
		runCtx, stopWorker := context.WithCancel(ctx)
		workerDone := make(chan error, 1)
		go func() { workerDone <- mailWorker.Run(runCtx, workerPool, workerClient, 2, 2*time.Second) }()
		<-started

		_, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.New().String(), DeliveryID: delRun, Action: mailrecover.ActionRetry,
			Actor: "ops-inv", Reason: "must reject running job",
			ExpectedStatus: "pending", ExpectedAttempt: 0,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
		}, handler)
		close(release)
		if !errors.Is(err, mailrecover.ErrRunning) {
			stopWorker()
			check(t, <-workerDone)
			t.Fatalf("retry while running returned %v, want ErrRunning", err)
		}
		pgtest.AwaitSQL(t, admin, 20*time.Second, 20*time.Millisecond, "SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1", delRun)
		stopWorker()
		check(t, <-workerDone)
		if decisionCount(t, delRun) != 0 {
			t.Fatalf("running retry recorded %d decisions, want 0", decisionCount(t, delRun))
		}

		delBad := createInvitation(t, "exceeded-max@example.test")
		_, err = admin.Exec(ctx, "UPDATE app.mail_deliveries SET status='retryable', attempt_count=2 WHERE delivery_id=$1", delBad)
		check(t, err)
		var badJobID int64
		check(t, admin.QueryRow(ctx, `UPDATE app.river_job
			SET state='discarded', attempt=2, max_attempts=1, finalized_at=now()
			WHERE args @> jsonb_build_object('delivery_id', $1::text) RETURNING id`, delBad).Scan(&badJobID))

		callsBefore := mailSrv.Calls()
		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.New().String(), DeliveryID: delBad, Action: mailrecover.ActionRetry,
			Actor: "ops-inv", Reason: "stale attempt rejected",
			ExpectedStatus: "retryable", ExpectedAttempt: 2,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
		}, handler)
		if !errors.Is(err, mailrecover.ErrIneligible) {
			t.Fatalf("stale attempt returned %v, want ErrIneligible", err)
		}

		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.New().String(), DeliveryID: delBad, Action: mailrecover.ActionRetry,
			Actor: "ops-inv", Reason: "attempt exceeds max_attempts",
			ExpectedStatus: "retryable", ExpectedAttempt: 2,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 1,
		}, handler)
		if !errors.Is(err, mailrecover.ErrIneligible) {
			t.Fatalf("attempt > max_attempts returned %v, want ErrIneligible", err)
		}
		var unchanged bool
		check(t, admin.QueryRow(ctx, `SELECT state='discarded' AND attempt=2 AND max_attempts=1 AND finalized_at IS NOT NULL
			FROM app.river_job WHERE id=$1`, badJobID).Scan(&unchanged))
		if !unchanged || decisionCount(t, delBad) != 0 || mailSrv.Calls() != callsBefore {
			t.Fatalf("failed postcondition mutated state: unchanged=%v decisions=%d calls=%d", unchanged, decisionCount(t, delBad), mailSrv.Calls()-callsBefore)
		}
	})

	t.Run("concurrentRetryDecisionsBumpAttemptsOnce", func(t *testing.T) {
		delRace := createInvitation(t, "race-retry@example.test")
		_, err := admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", delRace)
		check(t, err)
		mailSrv.QueueFor(delRace, mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"})
		runUntil(t, `SELECT d.status='retryable' AND j.state='discarded' AND j.attempt=1 AND j.max_attempts=1
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, delRace)

		callsBefore := mailSrv.Calls()
		acceptedBefore := len(mailSrv.Accepted())
		start := make(chan struct{})
		type raceRes struct {
			rep mailrecover.Report
			err error
		}
		results := make(chan raceRes, 2)
		for _, actor := range []string{"ops-a", "ops-b"} {
			go func(op string) {
				<-start
				rep, runErr := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
					ID: uuid.New().String(), DeliveryID: delRace, Action: mailrecover.ActionRetry,
					Actor: op, Reason: "concurrent operator retry",
					ExpectedStatus: "retryable", ExpectedAttempt: 1,
					ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
				}, handler)
				results <- raceRes{rep: rep, err: runErr}
			}(actor)
		}
		close(start)
		r1, r2 := <-results, <-results
		oneWon := (r1.err == nil && errors.Is(r2.err, mailrecover.ErrIneligible)) ||
			(r2.err == nil && errors.Is(r1.err, mailrecover.ErrIneligible))
		if !oneWon {
			t.Fatalf("concurrent retry race: err1=%v err2=%v", r1.err, r2.err)
		}
		var state string
		var attempt, maxAttempts int
		var finalizedNil bool
		check(t, admin.QueryRow(ctx, `SELECT state::text, attempt, max_attempts, finalized_at IS NULL
			FROM app.river_job WHERE args @> jsonb_build_object('delivery_id', $1::text)`, delRace).
			Scan(&state, &attempt, &maxAttempts, &finalizedNil))
		if state != "available" || attempt != 1 || maxAttempts != 2 || !finalizedNil || decisionCount(t, delRace) != 1 {
			t.Fatalf("unexpected post-race state: state=%s attempt=%d max=%d finalizedNil=%v decisions=%d",
				state, attempt, maxAttempts, finalizedNil, decisionCount(t, delRace))
		}
		runUntil(t, `SELECT d.status='accepted' AND j.state='completed' AND j.attempt=2 AND j.max_attempts=2
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, delRace)
		if mailSrv.Calls()-callsBefore != 1 || len(mailSrv.Accepted())-acceptedBefore != 1 {
			t.Fatalf("concurrent retry produced wrong provider traffic: calls=%d accepted=%d",
				mailSrv.Calls()-callsBefore, len(mailSrv.Accepted())-acceptedBefore)
		}
	})

	t.Run("lostCommitThenCompletedDeliveryReplayNeverReopens", func(t *testing.T) {
		callsBefore := mailSrv.Calls()
		acceptedBefore := len(mailSrv.Accepted())

		delID := createInvitation(t, "lost-commit-replay@example.test")
		_, err := admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", delID)
		check(t, err)
		mailSrv.QueueFor(delID, mailtest.Action{DropAfterAccept: true})
		runUntil(t, `SELECT d.status='uncertain' AND j.state='discarded' AND j.attempt=1 AND j.max_attempts=1
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, delID)

		approval := mailrecover.Approval{
			ID: uuid.New().String(), DeliveryID: delID, Action: mailrecover.ActionRetryIdempotent,
			Actor: "ops-inv", Reason: "replay within idempotency window",
			ExpectedStatus: "uncertain", ExpectedAttempt: 1,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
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

		done := make(chan error, 1)
		go func() {
			_, runErr := mailrecover.Run(ctx, tracedPool, approval, handler)
			done <- runErr
		}()
		gate.Wait(t)
		gate.Drop()
		if err := <-done; !errors.Is(err, mailrecover.ErrOutcomeUnknown) {
			t.Fatalf("lost commit returned %v, want ErrOutcomeUnknown", err)
		}

		runUntil(t, `SELECT d.status='accepted' AND d.provider_replayed=true AND j.state='completed' AND j.attempt=2 AND j.max_attempts=2
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, delID)

		callsAfterComplete := mailSrv.Calls()
		replayed, err := mailrecover.Run(ctx, workerPool, approval, handler)
		check(t, err)
		if !replayed.AlreadyApplied || replayed.Status != "accepted" || replayed.JobState != "completed" ||
			replayed.JobAttempt != 2 || replayed.JobMaxAttempts != 2 || replayed.OperatorRetries != 1 {
			t.Fatalf("replay of completed approval returned unexpected report: %+v", replayed)
		}

		altered := approval
		altered.Reason = "altered reason with same decision_id"
		if _, err := mailrecover.Run(ctx, workerPool, altered, handler); !errors.Is(err, mailrecover.ErrConflict) {
			t.Fatalf("altered decision with same ID returned %v, want ErrConflict", err)
		}

		var stillClosed bool
		check(t, admin.QueryRow(ctx, `SELECT d.status='accepted' AND j.state='completed' AND j.attempt=2 AND j.max_attempts=2 AND j.finalized_at IS NOT NULL
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, delID).Scan(&stillClosed))
		if !stillClosed || decisionCount(t, delID) != 1 ||
			mailSrv.Calls() != callsAfterComplete || mailSrv.Calls()-callsBefore != 2 || len(mailSrv.Accepted())-acceptedBefore != 1 {
			t.Fatalf("replay or conflict reopened delivery: closed=%v decisions=%d calls=%d accepted=%d",
				stillClosed, decisionCount(t, delID), mailSrv.Calls()-callsBefore, len(mailSrv.Accepted())-acceptedBefore)
		}
	})
}
