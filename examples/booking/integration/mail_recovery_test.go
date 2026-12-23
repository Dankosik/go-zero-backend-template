//go:build integration

package booking_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/booking"
	"example.com/backend/examples/booking/jobs/prepare"
	"example.com/backend/examples/booking/jobs/producer"
	"example.com/backend/internal/platform/identity/bearer"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestBookingMailRecovery(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "booking", "app,worker")
	applied, err := migrate.Run(t.Context(), migrate.Options{
		Owner: "booking", Roles: []string{"app", "worker"}, River: jobsmigrate.River{},
		Dir: "../migrations", VerifyFile: "../verify.sql", Extension: "../jobs",
		Config: cluster.Config("booking_migrator"),
	})
	check(t, err)
	if applied != 3 {
		t.Fatalf("applied %d booking migrations, want 3", applied)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("booking"))
	check(t, err)
	defer admin.Close(t.Context())
	appPool, err := postgres.NewPool(ctx, "booking", cluster.Config("booking_app"))
	check(t, err)
	defer appPool.Close()
	workerCfg := cluster.Config("booking_worker")
	workerPool, err := postgres.NewWorkerPool(ctx, "booking", workerCfg)
	check(t, err)
	defer workerPool.Close()

	p, trust := issuer(t)
	_, err = admin.Exec(ctx, `WITH person AS (
		INSERT INTO app.customers (issuer, subject) VALUES ($1, 'employee') RETURNING account_id
	) INSERT INTO app.office_staff (customer_id, office, rooms, manages)
		SELECT account_id, 'west', ARRAY['R1','R2','R3','R4'], '{}'::text[] FROM person`, p.Issuer)
	check(t, err)

	enqueue, err := producer.New()
	check(t, err)
	api, err := booking.NewAPI(booking.APIConfig{
		Config: local.Config{
			Profile: "local", ListenOn: "127.0.0.1:8081", MaxConcurrent: 8,
			TimeoutMillis: 2000, MaxBytes: 4096,
		},
		Profile:  identity.Profile{ClientID: "booking-web", Audience: "booking-api"},
		Scope:    "booking.read",
		Trust:    trust,
		Pool:     appPool,
		Delivery: &booking.Delivery{AccessSQL: producer.AccessSQL, Enqueue: enqueue},
	})
	check(t, err)
	server, err := rest.NewServerless(api.Routes)
	check(t, err)

	postRoom := func(tb *testing.T, room string) (string, string) {
		tb.Helper()
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, reservations, strings.NewReader(`{"room":"`+room+`"}`))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", `"`+uuid.NewString()+`"`)
		r.Header.Set("Authorization", "Bearer "+p.SignAccess(tb, map[string]any{
			"sub": "employee", "scope": "booking.read booking.write",
		}))
		w := expect(tb, server.Serve, r, http.StatusCreated)
		var out struct{ ID string }
		check(tb, json.Unmarshal(w.Body.Bytes(), &out))
		var deliveryID string
		check(tb, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", out.ID).Scan(&deliveryID))
		return out.ID, deliveryID
	}

	mailSrv := mailtest.Start(t)
	client, err := resend.New(mailSrv.Config("Booking <no-reply@example.test>"))
	check(t, err)

	mailWorker := resendworker.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}

	runUntil := func(tb *testing.T, cond string, args ...any) {
		tb.Helper()
		run, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- mailWorker.Run(run, workerPool, client, 2, 2*time.Second) }()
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
		Transport:          client,
		CheckAccess:        prepare.CheckSourceAccess,
		DispatchSettleWait: 10 * time.Millisecond,
	}

	t.Run("contactFixedBeforeSendBy", func(t *testing.T) {
		resR1, delR1 := postRoom(t, "R1")
		_, err := admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", delR1)
		check(t, err)
		runUntil(t, `SELECT state='discarded' AND attempt=1 FROM app.river_job WHERE args @> jsonb_build_object('delivery_id', $1::text)`, delR1)

		inspected, err := mailrecover.Inspect(ctx, workerPool, delR1, handler)
		check(t, err)
		if inspected.Status != "retryable" || inspected.LastErrorCode != "mail_recipient_missing" ||
			inspected.AttemptCount != 0 || inspected.HadUncertain || inspected.JobState != "discarded" ||
			inspected.Eligible == nil || *inspected.Eligible || inspected.EligibilityReason != "mail_recipient_missing" {
			t.Fatalf("unexpected inspect before contact restore: %+v", inspected)
		}

		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delR1, Action: mailrecover.ActionRetry,
			Actor: "ops-booking", Reason: "premature retry before contact fix",
			ExpectedStatus: "retryable", ExpectedAttempt: 0,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
		}, handler)
		if !errors.Is(err, mailrecover.ErrIneligible) {
			t.Fatalf("retry without contact returned %v, want ErrIneligible", err)
		}
		if mailSrv.Calls() != 0 {
			t.Fatalf("premature retry contacted provider %d times", mailSrv.Calls())
		}
		var maxAttempts int
		check(t, admin.QueryRow(ctx, "SELECT max_attempts FROM app.river_job WHERE args @> jsonb_build_object('delivery_id', $1::text)", delR1).Scan(&maxAttempts))
		if maxAttempts != 1 {
			t.Fatalf("premature retry changed max_attempts to %d, want 1", maxAttempts)
		}

		_, err = admin.Exec(ctx, `INSERT INTO app.booking_contacts (customer_id, email)
			SELECT customer_id, 'fixed-r1@example.test' FROM app.office_staff`)
		check(t, err)

		binDir := t.TempDir()
		build := exec.CommandContext(ctx, "go", "build", "-o", filepath.Join(binDir, "mail-recover"), "../jobs/cmd/mail-recover")
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("build booking mail-recover: %v\n%s", err, out)
		}
		approvalPath := filepath.Join(binDir, "approval.json")
		approvalBytes, err := json.Marshal(mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delR1, Action: mailrecover.ActionRetry,
			Actor: "ops-booking", Reason: "contact row restored",
			ExpectedStatus: "retryable", ExpectedAttempt: 0,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
		})
		check(t, err)
		check(t, os.WriteFile(approvalPath, approvalBytes, 0o600))
		cfgBytes, err := json.Marshal(map[string]any{
			"Postgres":     workerCfg,
			"Operator":     "ops-booking",
			"ApprovalFile": approvalPath,
			"Mail":         mailSrv.Config("Booking <no-reply@example.test>"),
		})
		check(t, err)
		cfgPath := filepath.Join(binDir, "recover.json")
		check(t, os.WriteFile(cfgPath, cfgBytes, 0o600))

		cmd := exec.CommandContext(ctx, filepath.Join(binDir, "mail-recover"), "-f", cfgPath)
		stdout, err := cmd.Output()
		if err != nil {
			t.Fatalf("mail-recover failed: %v", err)
		}
		if strings.Contains(string(stdout), "@example.test") || strings.Contains(string(stdout), mailSrv.APIKey) {
			t.Fatalf("mail-recover leaked sensitive data: %s", stdout)
		}
		var rep mailrecover.Report
		check(t, json.Unmarshal(stdout, &rep))
		if rep.JobState != "available" || rep.JobMaxAttempts != 2 || rep.OperatorRetries != 1 {
			t.Fatalf("unexpected retry report: %+v", rep)
		}

		runUntil(t, `SELECT d.status='accepted' AND d.attempt_count=1 AND j.state='completed' AND j.attempt=2 AND j.max_attempts=2
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, delR1)

		var deliveryCount, jobCount int
		check(t, admin.QueryRow(ctx, "SELECT count(*) FROM app.mail_deliveries WHERE source_id=$1", resR1).Scan(&deliveryCount))
		check(t, admin.QueryRow(ctx, "SELECT count(*) FROM app.river_job WHERE queue=$1", mailenqueue.Queue).Scan(&jobCount))
		if deliveryCount != 1 || jobCount != 1 || mailSrv.Calls() != 1 || len(mailSrv.Accepted()) != 1 {
			t.Fatalf("unexpected counts for R1: deliveries=%d jobs=%d calls=%d accepted=%d",
				deliveryCount, jobCount, mailSrv.Calls(), len(mailSrv.Accepted()))
		}
		stored, ok := mailSrv.ByKey(delR1)
		if !ok || stored.To[0] != "fixed-r1@example.test" {
			t.Fatalf("unexpected R1 email: %+v", stored)
		}
	})

	t.Run("reissueAfterExpiredAndPermanentFailure", func(t *testing.T) {
		callsBefore := mailSrv.Calls()
		acceptedBefore := len(mailSrv.Accepted())

		_, err := admin.Exec(ctx, "DELETE FROM app.booking_contacts")
		check(t, err)
		resR2, delR2 := postRoom(t, "R2")
		_, err = admin.Exec(ctx, "UPDATE app.mail_deliveries SET send_by=clock_timestamp() WHERE delivery_id=$1", delR2)
		check(t, err)
		runUntil(t, `SELECT status='cancelled' AND cancel_reason='expired' FROM app.mail_deliveries WHERE delivery_id=$1`, delR2)

		_, err = admin.Exec(ctx, `INSERT INTO app.booking_contacts (customer_id, email)
			SELECT customer_id, 'fixed-r2@example.test' FROM app.office_staff`)
		check(t, err)

		reissueRep, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delR2, Action: mailrecover.ActionReissue,
			Actor: "ops-booking", Reason: "contact fixed after send_by",
			DependentOutcome: "single replacement confirmation authorized",
			ExpectedStatus:   "cancelled", ExpectedAttempt: 0,
			ExpectedJobState: "completed", ExpectedJobAttempt: 1,
			ReissueSendBy: time.Now().UTC().Add(time.Hour),
		}, handler)
		check(t, err)
		if reissueRep.ReplacementDeliveryID == "" || !reissueRep.Closed {
			t.Fatalf("unexpected reissue report for R2: %+v", reissueRep)
		}
		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delR2, Action: mailrecover.ActionReissue,
			Actor: "ops-booking", Reason: "second reissue blocked",
			DependentOutcome: "duplicate attempt",
			ExpectedStatus:   "cancelled", ExpectedAttempt: 0,
			ExpectedJobState: "completed", ExpectedJobAttempt: 1,
			ReissueSendBy: time.Now().UTC().Add(time.Hour),
		}, handler)
		if !errors.Is(err, mailrecover.ErrConflict) {
			t.Fatalf("second reissue returned %v, want ErrConflict", err)
		}
		runUntil(t, `SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1`, reissueRep.ReplacementDeliveryID)
		var r2Deliveries int
		check(t, admin.QueryRow(ctx, "SELECT count(*) FROM app.mail_deliveries WHERE source_id=$1", resR2).Scan(&r2Deliveries))
		if r2Deliveries != 2 || mailSrv.Calls()-callsBefore != 1 || len(mailSrv.Accepted())-acceptedBefore != 1 {
			t.Fatalf("R2 counts: deliveries=%d calls=%d accepted=%d", r2Deliveries, mailSrv.Calls()-callsBefore, len(mailSrv.Accepted())-acceptedBefore)
		}

		callsBeforeR3 := mailSrv.Calls()
		acceptedBeforeR3 := len(mailSrv.Accepted())
		resR3, delR3 := postRoom(t, "R3")
		mailSrv.QueueFor(delR3, mailtest.Action{Status: 422, ErrorName: "validation_error"})
		runUntil(t, `SELECT status='failed_permanent' FROM app.mail_deliveries WHERE delivery_id=$1`, delR3)
		r3Reissue, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delR3, Action: mailrecover.ActionReissue,
			Actor: "ops-booking", Reason: "422 fixed",
			DependentOutcome: "new delivery authorized after permanent rejection",
			ExpectedStatus:   "failed_permanent", ExpectedAttempt: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 1,
			ReissueSendBy: time.Now().UTC().Add(time.Hour),
		}, handler)
		check(t, err)
		runUntil(t, `SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1`, r3Reissue.ReplacementDeliveryID)
		var r3Deliveries int
		check(t, admin.QueryRow(ctx, "SELECT count(*) FROM app.mail_deliveries WHERE source_id=$1", resR3).Scan(&r3Deliveries))
		if r3Deliveries != 2 || mailSrv.Calls()-callsBeforeR3 != 2 || len(mailSrv.Accepted())-acceptedBeforeR3 != 1 {
			t.Fatalf("R3 counts: deliveries=%d calls=%d accepted=%d", r3Deliveries, mailSrv.Calls()-callsBeforeR3, len(mailSrv.Accepted())-acceptedBeforeR3)
		}
	})

	t.Run("changedEmailAfterUncertainAndMissingContactTrap", func(t *testing.T) {
		_, delR4 := postRoom(t, "R4")
		_, err := admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=2 WHERE args @> jsonb_build_object('delivery_id', $1::text)", delR4)
		check(t, err)
		mailSrv.QueueFor(delR4, mailtest.Action{DropAfterAccept: true})
		runUntil(t, `SELECT status='uncertain' AND uncertain_since IS NOT NULL FROM app.mail_deliveries WHERE delivery_id=$1`, delR4)

		_, err = admin.Exec(ctx, "DELETE FROM app.booking_contacts")
		check(t, err)
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('delivery_id', $1::text)", delR4)
		check(t, err)
		runUntil(t, `SELECT d.status='uncertain' AND d.last_error_code='mail_recipient_missing' AND j.state='discarded'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, delR4)

		_, err = admin.Exec(ctx, `INSERT INTO app.booking_contacts (customer_id, email)
			SELECT customer_id, 'different-r4@example.test' FROM app.office_staff`)
		check(t, err)

		callsBefore := mailSrv.Calls()
		inspected, err := mailrecover.Inspect(ctx, workerPool, delR4, handler)
		check(t, err)
		if !inspected.HadUncertain || inspected.HashMatches == nil || *inspected.HashMatches {
			t.Fatalf("expected hash mismatch after email change on uncertain delivery: %+v", inspected)
		}
		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delR4, Action: mailrecover.ActionRetry,
			Actor: "ops-booking", Reason: "wrongly treating missing contact as fresh",
			ExpectedStatus: "uncertain", ExpectedAttempt: 1,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 1,
		}, handler)
		if !errors.Is(err, mailrecover.ErrDenied) {
			t.Fatalf("plain retry on uncertain got %v, want ErrDenied", err)
		}
		_, err = mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delR4, Action: mailrecover.ActionRetryIdempotent,
			Actor: "ops-booking", Reason: "attempt replay with changed address",
			ExpectedStatus: "uncertain", ExpectedAttempt: 1,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 1,
		}, handler)
		if !errors.Is(err, mailrecover.ErrIneligible) {
			t.Fatalf("idempotent retry with changed address got %v, want ErrIneligible", err)
		}
		if mailSrv.Calls() != callsBefore {
			t.Fatalf("changed email after uncertain contacted provider %d times", mailSrv.Calls()-callsBefore)
		}

		disposed, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delR4, Action: mailrecover.ActionDispose,
			Actor: "ops-booking", Reason: "old address may have received original confirmation",
			DependentOutcome: "owner accepted residual uncertainty and closed old delivery",
			ExpectedStatus:   "uncertain", ExpectedAttempt: 1,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 2,
		}, handler)
		check(t, err)
		if disposed.Status != "needs_reconciliation" || disposed.UncertainSince == nil || !disposed.Closed {
			t.Fatalf("unexpected dispose state for R4: %+v", disposed)
		}
	})
}
