//go:build integration

package integration_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/httpprovider"
	"example.com/backend/examples/payments/internal/svc"
	payrecover "example.com/backend/examples/payments/recover"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/paymenttest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestPaymentRecoveryRiverRetry(t *testing.T) {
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

	appPool, err := postgres.NewPool(ctx, "payments", cluster.Config("payments_app"))
	check(t, err)
	defer appPool.Close()
	workerPool, err := postgres.NewWorkerPool(ctx, "payments", cluster.Config("payments_worker"))
	check(t, err)
	defer workerPool.Close()
	provPool, err := postgres.NewPool(ctx, "provider", cluster.Config("provider_app"))
	check(t, err)
	defer provPool.Close()

	sim := paymenttest.Start(t, provPool)
	workerClient, err := httpprovider.New(sim.Config())
	check(t, err)
	opClient, err := httpprovider.New(sim.OperatorConfig())
	check(t, err)

	paySvc, err := svc.New(appPool)
	check(t, err)

	const (
		tenantID    = "10000000-0000-4000-8000-0000000000aa"
		principalID = "20000000-0000-4000-8000-0000000000bb"
	)
	actor := svc.Actor{TenantID: tenantID, PrincipalID: principalID}
	recHandler := payrecover.Handler{
		Provider:           workerClient,
		Verify:             opClient.VerifyCharge,
		OnSettledTx:        payworker.RecordFactTx,
		DispatchSettleWait: 10 * time.Millisecond,
	}

	assertFacts := func(tb *testing.T, reservationID string, wantSucceeded, wantDeclined int) {
		tb.Helper()
		var succ, dec int
		check(tb, payAdmin.QueryRow(ctx, `SELECT
			count(*) FILTER (WHERE outcome = 'succeeded'),
			count(*) FILTER (WHERE outcome = 'declined')
			FROM app.payment_facts WHERE tenant_id = $1 AND reservation_id = $2`, tenantID, reservationID).Scan(&succ, &dec))
		if succ != wantSucceeded || dec != wantDeclined {
			tb.Fatalf("facts for %s: succeeded=%d declined=%d, want %d/%d", reservationID, succ, dec, wantSucceeded, wantDeclined)
		}
	}

	assertCounts := func(tb *testing.T, reservationID string, wantCmd, wantInq, wantDebits int) {
		tb.Helper()
		cmds, inqs, debits, err := sim.CountsForReservation(ctx, reservationID)
		check(tb, err)
		if cmds != wantCmd || inqs != wantInq || debits != wantDebits {
			tb.Fatalf("provider counts for %s: cmds=%d inqs=%d debits=%d, want %d/%d/%d",
				reservationID, cmds, inqs, debits, wantCmd, wantInq, wantDebits)
		}
	}

	decisionCount := func(tb *testing.T, paymentID string) int {
		tb.Helper()
		var n int
		check(tb, payAdmin.QueryRow(ctx, "SELECT count(*) FROM app.payment_recovery WHERE payment_id=$1", paymentID).Scan(&n))
		return n
	}

	startEscalatedPayment := func(tb *testing.T, maxAttempts int) (string, string, int64) {
		tb.Helper()
		resID := uuid.NewString()
		acc, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resID, OrderID: uuid.NewString(), AmountMinor: 3500, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(tb, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET max_attempts=2 WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
		check(tb, err)
		sim.QueueCharge(acc.PaymentID, paymenttest.ChargeAction{DropAfterCommit: true})
		sim.QueueInquiry(acc.PaymentID, paymenttest.InquiryAction{Status: http.StatusServiceUnavailable, ErrorCode: "upstream_down"})
		runWorkerUntil(tb, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='uncertain' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, acc.PaymentID)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, acc.PaymentID)
		check(tb, err)
		runWorkerUntil(tb, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT p.status='needs_reconciliation' AND j.state='cancelled' AND j.attempt=2
				FROM app.payments p JOIN app.river_job j ON j.args @> jsonb_build_object('payment_id', p.payment_id::text)
				WHERE p.payment_id=$1`, acc.PaymentID)
		var jobID int64
		check(tb, payAdmin.QueryRow(ctx, `UPDATE app.river_job SET max_attempts=$2 WHERE args @> jsonb_build_object('payment_id', $1::text) RETURNING id`, acc.PaymentID, maxAttempts).Scan(&jobID))
		return resID, acc.PaymentID, jobID
	}

	t.Run("missingWrongKindQueueRunningStaleAndExceededMaxAttempts", func(t *testing.T) {
		for _, mode := range []string{"missing", "wrong_kind", "wrong_queue"} {
			t.Run(mode, func(t *testing.T) {
				resID, payID, jobID := startEscalatedPayment(t, 10)
				switch mode {
				case "missing":
					_, err = payAdmin.Exec(ctx, "DELETE FROM app.river_job WHERE id=$1", jobID)
				case "wrong_kind":
					_, err = payAdmin.Exec(ctx, "UPDATE app.river_job SET kind='foreign_payment_v1' WHERE id=$1", jobID)
				case "wrong_queue":
					_, err = payAdmin.Exec(ctx, "UPDATE app.river_job SET queue='foreign_queue' WHERE id=$1", jobID)
				}
				check(t, err)

				_, err = payrecover.Run(ctx, workerPool, payrecover.Approval{
					ID: uuid.NewString(), PaymentID: payID, Action: payrecover.ActionRequeueInquiry,
					Actor: "ops-pay", Reason: "must fail on " + mode,
					ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
					ExpectedJobState: "cancelled", ExpectedJobAttempt: 2, Budget: 1,
				}, recHandler)
				if !errors.Is(err, payrecover.ErrIneligible) {
					t.Fatalf("%s returned %v, want ErrIneligible", mode, err)
				}
				var status string
				check(t, payAdmin.QueryRow(ctx, "SELECT status FROM app.payments WHERE payment_id=$1", payID).Scan(&status))
				if status != "needs_reconciliation" || decisionCount(t, payID) != 0 {
					t.Fatalf("%s mutated payment or audit: status=%s decisions=%d", mode, status, decisionCount(t, payID))
				}
				assertCounts(t, resID, 1, 1, 1)
				if mode != "missing" {
					var unchanged bool
					check(t, payAdmin.QueryRow(ctx, `SELECT state='cancelled' AND attempt=2 AND max_attempts=10 AND finalized_at IS NOT NULL
						FROM app.river_job WHERE id=$1`, jobID).Scan(&unchanged))
					if !unchanged {
						t.Fatalf("%s mutated river_job", mode)
					}
					_, err = payAdmin.Exec(ctx, "DELETE FROM app.river_job WHERE id=$1", jobID)
					check(t, err)
				}
			})
		}

		t.Run("running_job_rejected", func(t *testing.T) {
			resRun := uuid.NewString()
			accRun, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
				ReservationID: resRun, OrderID: uuid.NewString(), AmountMinor: 3600, Currency: "USD", PaymentToken: "tok_synth_ok",
			})
			check(t, err)
			started := make(chan struct{})
			release := make(chan struct{})
			sim.QueueCharge(accRun.PaymentID, paymenttest.ChargeAction{Started: started, Block: release})

			r := jobs.NewRegistry()
			r.SetStopBudget(payworker.DefaultSoftStop, payworker.DefaultDrain)
			jobs.Register(r, payenqueue.Queue, 1, &payworker.Worker{
				Pool: workerPool, Provider: workerClient, OnSettledTx: payworker.RecordFactTx, CallTimeout: 5 * time.Second,
			})
			wCtx, wStop := context.WithCancel(ctx)
			wDone := make(chan error, 1)
			go func() { wDone <- jobs.Run(wCtx, workerPool, r) }()
			<-started

			_, err = payrecover.Run(ctx, workerPool, payrecover.Approval{
				ID: uuid.NewString(), PaymentID: accRun.PaymentID, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "must fail while running",
				ExpectedStatus: "dispatching", ExpectedDispatchCount: 1, ExpectedInquiryCount: 0,
				ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
			}, recHandler)
			close(release)
			if !errors.Is(err, payrecover.ErrRunning) {
				wStop()
				check(t, <-wDone)
				t.Fatalf("requeue while running returned %v, want ErrRunning", err)
			}
			pgtest.AwaitSQL(t, payAdmin, 20*time.Second, 20*time.Millisecond, `SELECT status='succeeded' FROM app.payments WHERE payment_id=$1`, accRun.PaymentID)
			wStop()
			check(t, <-wDone)
			if decisionCount(t, accRun.PaymentID) != 0 {
				t.Fatalf("running requeue recorded %d decisions", decisionCount(t, accRun.PaymentID))
			}
			assertCounts(t, resRun, 1, 0, 1)
			assertFacts(t, resRun, 1, 0)
		})

		t.Run("stale_attempt_and_attempt_exceeds_max_attempts", func(t *testing.T) {
			resBad, payBad, jobID := startEscalatedPayment(t, 1)
			_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='discarded', attempt=3, max_attempts=2, finalized_at=now() WHERE id=$1`, jobID)
			check(t, err)

			_, err = payrecover.Run(ctx, workerPool, payrecover.Approval{
				ID: uuid.NewString(), PaymentID: payBad, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "stale attempt rejected",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
				ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 1,
			}, recHandler)
			if !errors.Is(err, payrecover.ErrIneligible) {
				t.Fatalf("stale attempt returned %v, want ErrIneligible", err)
			}

			_, err = payrecover.Run(ctx, workerPool, payrecover.Approval{
				ID: uuid.NewString(), PaymentID: payBad, Action: payrecover.ActionRequeueInquiry,
				Actor: "ops-pay", Reason: "attempt > max_attempts must fail and roll back payment update",
				ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
				ExpectedJobState: "discarded", ExpectedJobAttempt: 3, Budget: 1,
			}, recHandler)
			if !errors.Is(err, payrecover.ErrIneligible) {
				t.Fatalf("attempt > max_attempts returned %v, want ErrIneligible", err)
			}

			var unchanged bool
			check(t, payAdmin.QueryRow(ctx, `SELECT p.status='needs_reconciliation' AND j.state='discarded'
				AND j.attempt=3 AND j.max_attempts=2 AND j.finalized_at IS NOT NULL
				FROM app.payments p JOIN app.river_job j ON j.id=$2 WHERE p.payment_id=$1`, payBad, jobID).Scan(&unchanged))
			if !unchanged || decisionCount(t, payBad) != 0 {
				t.Fatalf("failed postcondition mutated payment or job: unchanged=%v decisions=%d", unchanged, decisionCount(t, payBad))
			}
			assertCounts(t, resBad, 1, 1, 1)
			assertFacts(t, resBad, 0, 0)
		})
	})

	t.Run("requeueInquiryCapsSingleAdditionalAttemptWhilePreDispatchKeepsBudget", func(t *testing.T) {
		resCap, payCap, jobCap := startEscalatedPayment(t, 10)
		rep, err := payrecover.Run(ctx, workerPool, payrecover.Approval{
			ID: uuid.NewString(), PaymentID: payCap, Action: payrecover.ActionRequeueInquiry,
			Actor: "ops-pay", Reason: "exactly one additional inquiry",
			ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2, Budget: 1,
		}, recHandler)
		check(t, err)
		if rep.Status != "uncertain" || rep.JobState != "available" || rep.JobAttempt != 2 || rep.JobMaxAttempts != 3 {
			t.Fatalf("requeue_inquiry did not cap max_attempts to attempt+1: %+v", rep)
		}
		var dbMax int
		check(t, payAdmin.QueryRow(ctx, `SELECT max_attempts FROM app.river_job WHERE id=$1`, jobCap).Scan(&dbMax))
		if dbMax != 3 {
			t.Fatalf("river_job.max_attempts = %d, want 3", dbMax)
		}

		sim.QueueInquiry(payCap, paymenttest.InquiryAction{Status: http.StatusServiceUnavailable, ErrorCode: "still_down"})
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT p.status='needs_reconciliation' AND p.inquiry_count=2 AND j.state='cancelled' AND j.attempt=3 AND j.max_attempts=3
				FROM app.payments p JOIN app.river_job j ON j.id=$2 WHERE p.payment_id=$1`, payCap, jobCap)
		assertCounts(t, resCap, 1, 2, 1)
		assertFacts(t, resCap, 0, 0)

		resPre := uuid.NewString()
		accPre, _, err := paySvc.StartPayment(ctx, actor, uuid.NewString(), svc.StartRequest{
			ReservationID: resPre, OrderID: uuid.NewString(), AmountMinor: 3700, Currency: "USD", PaymentToken: "tok_synth_ok",
		})
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.payments SET status='retryable' WHERE payment_id=$1`, accPre.PaymentID)
		check(t, err)
		_, err = payAdmin.Exec(ctx, `UPDATE app.river_job SET state='discarded', attempt=2, max_attempts=10, finalized_at=now() WHERE args @> jsonb_build_object('payment_id', $1::text)`, accPre.PaymentID)
		check(t, err)
		preRep, err := payrecover.Run(ctx, workerPool, payrecover.Approval{
			ID: uuid.NewString(), PaymentID: accPre.PaymentID, Action: payrecover.ActionRetryPreDispatch,
			Actor: "ops-pay", Reason: "pre-dispatch keeps configured attempt budget",
			ExpectedStatus: "retryable", ExpectedDispatchCount: 0, ExpectedInquiryCount: 0,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 1,
		}, recHandler)
		check(t, err)
		if preRep.JobState != "available" || preRep.JobAttempt != 2 || preRep.JobMaxAttempts != 10 {
			t.Fatalf("retry_pre_dispatch unexpectedly altered max_attempts: %+v", preRep)
		}
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND dispatch_count=1 FROM app.payments WHERE payment_id=$1`, accPre.PaymentID)
		assertCounts(t, resPre, 1, 0, 1)
		assertFacts(t, resPre, 1, 0)
	})

	t.Run("concurrentRequeueDecisionsAndLostCommitCompletedReplay", func(t *testing.T) {
		resRace, payRace, jobRace := startEscalatedPayment(t, 10)
		start := make(chan struct{})
		type raceRes struct {
			rep payrecover.Report
			err error
		}
		results := make(chan raceRes, 2)
		for _, actorName := range []string{"ops-a", "ops-b"} {
			go func(op string) {
				<-start
				rep, runErr := payrecover.Run(ctx, workerPool, payrecover.Approval{
					ID: uuid.NewString(), PaymentID: payRace, Action: payrecover.ActionRequeueInquiry,
					Actor: op, Reason: "concurrent requeue inquiry",
					ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
					ExpectedJobState: "cancelled", ExpectedJobAttempt: 2, Budget: 1,
				}, recHandler)
				results <- raceRes{rep: rep, err: runErr}
			}(actorName)
		}
		close(start)
		r1, r2 := <-results, <-results
		oneWon := (r1.err == nil && errors.Is(r2.err, payrecover.ErrIneligible)) ||
			(r2.err == nil && errors.Is(r1.err, payrecover.ErrIneligible))
		if !oneWon {
			t.Fatalf("concurrent requeue race: err1=%v err2=%v", r1.err, r2.err)
		}
		var raceOK bool
		check(t, payAdmin.QueryRow(ctx, `SELECT p.status='uncertain' AND j.state='available' AND j.attempt=2 AND j.max_attempts=3 AND j.finalized_at IS NULL
			FROM app.payments p JOIN app.river_job j ON j.id=$2 WHERE p.payment_id=$1`, payRace, jobRace).Scan(&raceOK))
		if !raceOK || decisionCount(t, payRace) != 1 {
			t.Fatalf("unexpected concurrent requeue state: ok=%v decisions=%d", raceOK, decisionCount(t, payRace))
		}
		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT status='succeeded' AND dispatch_count=1 AND inquiry_count=2 FROM app.payments WHERE payment_id=$1`, payRace)
		assertCounts(t, resRace, 1, 2, 1)
		assertFacts(t, resRace, 1, 0)

		resLost, payLost, jobLost := startEscalatedPayment(t, 10)
		approval := payrecover.Approval{
			ID: uuid.NewString(), PaymentID: payLost, Action: payrecover.ActionRequeueInquiry,
			Actor: "ops-pay", Reason: "requeue with lost commit reply",
			ExpectedStatus: "needs_reconciliation", ExpectedDispatchCount: 1, ExpectedInquiryCount: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2, Budget: 1,
		}
		gate := cluster.Gate(t, "payments_worker")
		gatePool, err := postgres.NewWorkerPool(ctx, "payments", gate.Config)
		check(t, err)
		defer gatePool.Close()
		tracedCfg := gatePool.Config()
		tracedCfg.ConnConfig.Tracer = &commitTracer{onCommit: gate.Hold}
		tracedPool, err := pgxpool.NewWithConfig(ctx, tracedCfg)
		check(t, err)
		defer tracedPool.Close()

		done := make(chan error, 1)
		go func() {
			_, runErr := payrecover.Run(ctx, tracedPool, approval, recHandler)
			done <- runErr
		}()
		gate.Wait(t)
		gate.Drop()
		if err := <-done; !errors.Is(err, payrecover.ErrOutcomeUnknown) {
			t.Fatalf("lost requeue commit returned %v, want ErrOutcomeUnknown", err)
		}

		runWorkerUntil(t, ctx, payAdmin, workerPool, workerClient, 50*time.Millisecond,
			`SELECT p.status='succeeded' AND p.dispatch_count=1 AND p.inquiry_count=2 AND j.state='completed' AND j.attempt=3 AND j.max_attempts=3
				FROM app.payments p JOIN app.river_job j ON j.id=$2 WHERE p.payment_id=$1`, payLost, jobLost)

		replayed, err := payrecover.Run(ctx, workerPool, approval, recHandler)
		check(t, err)
		if !replayed.AlreadyApplied || replayed.Status != "succeeded" || replayed.JobState != "completed" ||
			replayed.JobAttempt != 3 || replayed.JobMaxAttempts != 3 || replayed.OperatorRequeues != 1 {
			t.Fatalf("replay of completed requeue returned unexpected report: %+v", replayed)
		}

		altered := approval
		altered.Reason = "altered reason with same decision_id"
		if _, err := payrecover.Run(ctx, workerPool, altered, recHandler); !errors.Is(err, payrecover.ErrConflict) {
			t.Fatalf("altered decision with same ID returned %v, want ErrConflict", err)
		}

		var stillSettled bool
		check(t, payAdmin.QueryRow(ctx, `SELECT p.status='succeeded' AND j.state='completed' AND j.attempt=3 AND j.max_attempts=3 AND j.finalized_at IS NOT NULL
			FROM app.payments p JOIN app.river_job j ON j.id=$2 WHERE p.payment_id=$1`, payLost, jobLost).Scan(&stillSettled))
		if !stillSettled || decisionCount(t, payLost) != 1 {
			t.Fatalf("replay or conflict reopened payment: settled=%v decisions=%d", stillSettled, decisionCount(t, payLost))
		}
		assertCounts(t, resLost, 1, 2, 1)
		assertFacts(t, resLost, 1, 0)
	})
}
