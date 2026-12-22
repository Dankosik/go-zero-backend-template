//go:build integration

package integration_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/event"
	inbox "example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/internal/platform/jobs"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/resend"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/pgtest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestInboxRedriveDoesNotResumeUncertainMail(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "mailinbox", "worker")

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	migCfg := cluster.Config("mailinbox_migrator")
	migCfg.MaxConns = 1
	migPool, err := postgres.NewMigrationPool(ctx, "mailinbox", migCfg)
	if err != nil {
		t.Fatal(err)
	}
	rel, err := (jobsmigrate.River{}).Plan()
	if err != nil {
		t.Fatal(err)
	}
	if err := (jobsmigrate.River{}).Apply(ctx, migPool, rel); err != nil {
		t.Fatal(err)
	}
	execSchema := func(raw string) {
		t.Helper()
		sql := strings.ReplaceAll(raw, "__APP__", "mailinbox_worker")
		sql = strings.ReplaceAll(sql, "__OWNER__", "mailinbox")
		if _, err := migPool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	execSchema(`GRANT USAGE ON SEQUENCE app.river_job_id_seq TO mailinbox_worker;
		GRANT EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) TO mailinbox_worker;
		GRANT SELECT, INSERT (id, args, created_at, kind, max_attempts, metadata, priority, queue, scheduled_at, state, tags, unique_key, unique_states), UPDATE (kind) ON app.river_job TO mailinbox_worker;
		GRANT DELETE, UPDATE (attempt, attempted_at, attempted_by, errors, finalized_at, max_attempts, metadata, scheduled_at, state) ON app.river_job TO mailinbox_worker;
		GRANT SELECT, INSERT, UPDATE (updated_at), DELETE ON app.river_queue TO mailinbox_worker;
		GRANT SELECT, INSERT (leader_id, elected_at, expires_at), UPDATE (expires_at), DELETE ON app.river_leader TO mailinbox_worker;`)
	for _, path := range []string{
		"../../../internal/platform/inbox/consume/schema.sql",
		"../../messaging/audit/migrations/00002_redrive.sql",
		"../../../internal/platform/mail/enqueue/schema.sql",
		"../../../internal/platform/mail/recover/schema.sql",
	} {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		sql := strings.ReplaceAll(string(data), "audit_worker", "mailinbox_worker")
		execSchema(sql)
	}
	migPool.Close()

	admin, err := pgx.Connect(ctx, cluster.AdminDSN("mailinbox"))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(t.Context())
	pool, err := postgres.NewWorkerPool(ctx, "mailinbox", cluster.Config("mailinbox_worker"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	inserter, err := jobenqueue.NewInserter()
	if err != nil {
		t.Fatal(err)
	}
	binding := event.Binding{
		Subject: "invitations.created.v1",
		Source:  "urn:example:invitations",
		Type:    "example.invitations.created.v1",
		Schema:  "urn:example:invitations:created:v1",
	}
	const logicalConsumer = "mail.invitation_created"

	deliveryKeyFor := func(eventID string) string {
		return logicalConsumer + ":" + eventID
	}

	apply := inbox.Handle(
		func(msg event.Message) (event.Identity, string, error) {
			id, err := binding.Parse(msg)
			if err != nil {
				return event.Identity{}, "", err
			}
			return id, id.Entity, nil
		},
		func(ctx context.Context, tx pgx.Tx, _ inbox.Delivery, id event.Identity, sourceID string) error {
			_, _, err := mailenqueue.RecordTx(ctx, tx, inserter, mailenqueue.Spec{
				DeliveryKey:     deliveryKeyFor(id.ID),
				SourceKind:      "invitation_event",
				SourceID:        sourceID,
				TemplateName:    "invitation",
				TemplateVersion: 1,
				SendBy:          time.Now().UTC().Add(24 * time.Hour),
			})
			return err
		},
	)

	match := func(ctx context.Context, tx pgx.Tx, d inbox.Delivery) (bool, error) {
		id, err := binding.Parse(d.Message)
		if err != nil {
			return false, err
		}
		ok, err := inbox.Match(ctx, tx, d.LogicalConsumer, id)
		if err != nil || !ok {
			return ok, err
		}
		var hasDelivery bool
		err = tx.QueryRow(ctx, `SELECT EXISTS (
			SELECT FROM app.mail_deliveries WHERE delivery_key=$1 AND source_id=$2
		)`, deliveryKeyFor(id.ID), id.Entity).Scan(&hasDelivery)
		return hasDelivery, err
	}

	eventUUID, err := uuid.NewV7()
	if err != nil {
		t.Fatal(err)
	}
	eventID := eventUUID.String()
	entityID := uuid.NewString()
	msg, err := binding.Encode(eventID, entityID, 1, time.Now().UTC(), []byte(`{"invitation_id":"`+entityID+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	delivery := inbox.Delivery{
		LogicalConsumer: logicalConsumer,
		Stream:          "INVITATIONS",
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
	if err := admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE delivery_key=$1", deliveryKeyFor(eventID)).Scan(&deliveryID); err != nil {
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
			Pool: pool, Transport: client, Prepare: prepareFn, SendTimeout: 2 * time.Second,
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
	if err := inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
		return inbox.CaptureTx(ctx, tx, dupDelivery, inbox.Exhausted)
	}); err != nil {
		t.Fatal(err)
	}
	var dupQuarantineID string
	if err := admin.QueryRow(ctx, "SELECT quarantine_id::text FROM app.inbox_quarantine WHERE stream_sequence=2").Scan(&dupQuarantineID); err != nil {
		t.Fatal(err)
	}
	dupRep, err := redrive.Run(ctx, pool, redrive.Approval{
		ID: uuid.NewString(), Actor: "ops-inbox", Consumer: logicalConsumer,
		CaseID: dupQuarantineID, Action: redrive.ActionRedrive,
		Reason: "duplicate sequence redrive must be a no-op for mail", Budget: 1,
	}, redrive.Handler{Apply: apply, Match: match})
	if err != nil || dupRep.State != redrive.StateResolvedRedriven {
		t.Fatalf("duplicate inbox redrive failed: %+v, %v", dupRep, err)
	}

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
