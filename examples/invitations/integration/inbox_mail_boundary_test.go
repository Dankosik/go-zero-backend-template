//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/examples/invitations/events/mail/subscriber"
	"example.com/backend/examples/invitations/events/producer"
	inbox "example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/internal/platform/jobs"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/resend"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestInboxRedriveDoesNotResumeUncertainMail(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "mail", "worker")
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	_, err := migrate.Run(ctx, migrate.Options{
		Owner: "mail", Roles: []string{"worker"}, River: jobsmigrate.River{},
		Dir: "../events/mail/migrations", VerifyFile: "../events/mail/verify.sql",
		Config: cluster.Config("mail_migrator"),
	})
	check(t, err)
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("mail"))
	check(t, err)
	defer admin.Close(t.Context())
	pool, err := postgres.NewWorkerPool(ctx, "mail", cluster.Config("mail_worker"))
	check(t, err)
	defer pool.Close()
	check(t, mailrecover.CheckAccess(ctx, pool))
	check(t, subscriber.CheckAccess(ctx, pool))
	apply, err := subscriber.NewApply()
	check(t, err)
	match := subscriber.Match
	const logicalConsumer = "mail.invitation_created"
	eventUUID, err := uuid.NewV7()
	check(t, err)
	entityID := uuid.NewString()
	createdAt := time.Now().UTC().Truncate(time.Second)
	msg, err := producer.Created(eventUUID.String(), entityID, createdAt)
	check(t, err)
	delivery := inbox.Delivery{
		LogicalConsumer: logicalConsumer,
		Stream:          contract.Stream,
		Generation:      "gen-1",
		Sequence:        1,
		Message:         msg,
		Final:           true,
	}

	if err := inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
		return inbox.CaptureTx(ctx, tx, delivery, inbox.Exhausted)
	}); err != nil {
		t.Fatal(err)
	}
	var quarantineID string
	if err := admin.QueryRow(ctx, "SELECT quarantine_id::text FROM app.inbox_quarantine WHERE stream_sequence=1").Scan(&quarantineID); err != nil {
		t.Fatal(err)
	}

	report, err := redrive.Run(ctx, pool, redrive.Approval{
		ID: uuid.NewString(), Actor: "ops-inbox", Consumer: logicalConsumer,
		CaseID: quarantineID, Action: redrive.ActionRedrive,
		Reason: "subscriber recovered before first commit", Budget: 1,
	}, redrive.Handler{Apply: apply, Match: match})
	if err != nil || report.State != redrive.StateResolvedRedriven {
		t.Fatalf("initial inbox redrive failed: %+v, %v", report, err)
	}

	var deliveryID string
	if err := admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE delivery_key=$1 AND send_by=$2", "invitation:"+entityID, createdAt.Add(24*time.Hour)).Scan(&deliveryID); err != nil {
		t.Fatal(err)
	}

	mailSrv := mailtest.Start(t)
	mailSrv.QueueFor(deliveryID, mailtest.Action{DropAfterAccept: true})
	client, err := resend.New(mailSrv.Config("Invitations <no-reply@example.test>"))
	if err != nil {
		t.Fatal(err)
	}
	prepareFn := func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
		return mailworker.Ready("guest@example.test", mailtemplate.Rendered{
			Subject: "Invitation", Text: "Hello", HTML: "<p>Hello</p>",
		}), nil
	}

	runWorkerUntil := func(cond string, args ...any) {
		t.Helper()
		reg := jobs.NewRegistry()
		reg.SetStopBudget(mailworker.DefaultSoftStop, mailworker.DefaultDrain)
		jobs.Register(reg, mailenqueue.Queue, 1, &mailworker.Worker{
			Pool: pool, Transport: client, PrepareTx: prepareFn, SendTimeout: 2 * time.Second,
		})
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- jobs.Run(runCtx, pool, reg) }()
		defer func() {
			stop()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}()
		for {
			var matched bool
			if err := admin.QueryRow(ctx, cond, args...).Scan(&matched); err != nil {
				t.Fatal(err)
			}
			if matched {
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
	}

	runWorkerUntil(`SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$1`, deliveryID)
	if _, err := admin.Exec(ctx, "UPDATE app.mail_deliveries SET uncertain_since=now()-interval '23 hours' WHERE delivery_id=$1", deliveryID); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args @> jsonb_build_object('delivery_id', $1::text)", deliveryID); err != nil {
		t.Fatal(err)
	}
	runWorkerUntil(`SELECT d.status='needs_reconciliation' AND j.state='cancelled'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, deliveryID)

	callsBeforeReplay := mailSrv.Calls()
	if err := inbox.Process(ctx, pool, delivery, apply); err != nil {
		t.Fatalf("duplicate inbox delivery failed: %v", err)
	}

	dupDelivery := delivery
	dupDelivery.Sequence = 2
	another, err := uuid.NewV7()
	check(t, err)
	dupDelivery.Message, err = producer.Created(another.String(), entityID, createdAt.Add(time.Minute))
	check(t, err)
	if err := inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
		return inbox.CaptureTx(ctx, tx, dupDelivery, inbox.Exhausted)
	}); err != nil {
		t.Fatal(err)
	}
	var dupQuarantineID string
	if err := admin.QueryRow(ctx, "SELECT quarantine_id::text FROM app.inbox_quarantine WHERE stream_sequence=2").Scan(&dupQuarantineID); err != nil {
		t.Fatal(err)
	}
	approval := redrive.Approval{
		ID: uuid.NewString(), Actor: "ops-inbox", Consumer: logicalConsumer,
		CaseID: dupQuarantineID, Action: redrive.ActionRedrive,
		Reason: "another event for an existing invitation", Budget: 1,
	}
	dir := t.TempDir()
	settings, err := json.Marshal(map[string]any{"Postgres": cluster.Config("mail_worker"), "Approval": approval})
	check(t, err)
	config := filepath.Join(dir, "decision.json")
	check(t, os.WriteFile(config, settings, 0o600))
	bin := filepath.Join(dir, "inbox-redrive")
	if out, err := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-o", bin, "../events/mail/cmd/inbox-redrive").CombinedOutput(); err != nil {
		t.Fatalf("build inbox redrive: %v\n%s", err, out)
	}
	out, err := exec.CommandContext(ctx, bin, "-f", config).Output()
	check(t, err)
	var dupRep redrive.Report
	check(t, json.Unmarshal(out, &dupRep))
	if dupRep.State != redrive.StateResolvedRedriven || dupRep.EventID != another.String() {
		t.Fatalf("second inbox redrive: %+v", dupRep)
	}

	expect(t, admin, "SELECT count(*)=2 FROM app.inbox")
	expect(t, admin, "SELECT send_by=$1 FROM app.mail_deliveries WHERE delivery_id=$2", createdAt.Add(24*time.Hour), deliveryID)
	var deliveries, mailJobs int
	var status, jobState string
	if err := admin.QueryRow(ctx, "SELECT count(*) FROM app.mail_deliveries").Scan(&deliveries); err != nil {
		t.Fatal(err)
	}
	if err := admin.QueryRow(ctx, "SELECT count(*) FROM app.river_job WHERE queue=$1", mailenqueue.Queue).Scan(&mailJobs); err != nil {
		t.Fatal(err)
	}
	if err := admin.QueryRow(ctx, `SELECT d.status, j.state::text
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, deliveryID).Scan(&status, &jobState); err != nil {
		t.Fatal(err)
	}
	if deliveries != 1 || mailJobs != 1 || status != "needs_reconciliation" || jobState != "cancelled" || mailSrv.Calls() != callsBeforeReplay {
		t.Fatalf("inbox replay disturbed uncertain mail: deliveries=%d jobs=%d status=%s jobState=%s calls=%d",
			deliveries, mailJobs, status, jobState, mailSrv.Calls()-callsBeforeReplay)
	}

	stored, ok := mailSrv.ByKey(deliveryID)
	if !ok {
		t.Fatal("missing stored email")
	}
	opClient, err := resend.New(mailSrv.OperatorConfig("Invitations <no-reply@example.test>"))
	if err != nil {
		t.Fatal(err)
	}
	confirmed, err := mailrecover.Run(ctx, pool, mailrecover.Approval{
		ID: uuid.NewString(), DeliveryID: deliveryID, Action: mailrecover.ActionConfirmAccepted,
		Actor: "ops-mail", Reason: "confirmed after inbox boundary check",
		ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
		ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
		ProviderName: "resend", ProviderMessageID: stored.ID, RequireProviderCheck: true,
	}, mailrecover.Handler{
		Prepare: prepareFn,
		Verify: func(ctx context.Context, delID, msgID string) (mailrecover.VerifiedMessage, error) {
			st, err := opClient.VerifyDelivery(ctx, delID, msgID)
			if err != nil {
				return mailrecover.VerifiedMessage{}, err
			}
			return mailrecover.VerifiedMessage{
				ProviderName:      opClient.ProviderName(),
				ProviderMessageID: st.ID,
				DedupeScope:       opClient.DedupeScope(),
				DeliveryIDTag:     delID,
				AcceptedAt:        st.AcceptedTime(),
			}, nil
		},
	})
	if err != nil || confirmed.Status != "accepted" {
		t.Fatalf("mail confirm_accepted failed: %+v, %v", confirmed, err)
	}

	if _, err := admin.Exec(ctx, "DELETE FROM app.river_job WHERE queue=$1", mailenqueue.Queue); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	matchedAfterCleanup, err := match(ctx, tx, delivery)
	if err != nil || !matchedAfterCleanup {
		t.Fatalf("inbox match failed after completed river job cleanup: matched=%v err=%v", matchedAfterCleanup, err)
	}
}
