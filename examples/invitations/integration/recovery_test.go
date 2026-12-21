//go:build integration

package integration_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"example.com/backend/examples/invitations/jobs/producer"
	"example.com/backend/examples/invitations/jobs/worker"
	platform "example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/pgtest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type stopAfterCompletion struct{ stop context.CancelFunc }

func (s *stopAfterCompletion) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.Contains(q.SQL, "JobSetStateIfRunningMany") {
		return context.WithValue(ctx, s, true)
	}
	return ctx
}

func (s *stopAfterCompletion) TraceQueryEnd(ctx context.Context, c *pgx.Conn, q pgx.TraceQueryEndData) {
	if ctx.Value(s) == true && q.Err == nil && c.PgConn().TxStatus() == 'T' {
		s.stop()
		<-ctx.Done()
	}
}

type zeroWindowTransport struct {
	inner mailworker.Transport
}

func (z zeroWindowTransport) Send(ctx context.Context, req mailworker.ProviderRequest) (mailworker.SendResult, error) {
	return z.inner.Send(ctx, req)
}

func (zeroWindowTransport) IdempotencyWindow() time.Duration { return 0 }

func TestInvitationDispatch(t *testing.T) {
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../jobs")
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("invitations"))
	check(t, err)
	defer admin.Close(t.Context())
	app, err := postgres.NewPool(ctx, "invitations", cluster.Config("invitations_app"))
	check(t, err)
	defer app.Close()
	pool, err := postgres.NewWorkerPool(ctx, "invitations", cluster.Config("invitations_worker"))
	check(t, err)
	defer pool.Close()
	enqueue, err := producer.New()
	check(t, err)

	mailSrv := mailtest.Start(t)
	client, err := resend.New(mailSrv.Config("Invitations <no-reply@example.test>"))
	check(t, err)

	exec := func(query string, args ...any) {
		t.Helper()
		_, err := admin.Exec(ctx, query, args...)
		check(t, err)
	}
	matches := func(query string, args ...any) bool {
		t.Helper()
		var ok bool
		check(t, admin.QueryRow(ctx, query, args...).Scan(&ok))
		return ok
	}
	assert := func(query string, args ...any) {
		t.Helper()
		if !matches(query, args...) {
			t.Fatalf("condition failed: %s", query)
		}
	}
	deliveryIDFor := func(invID string) string {
		t.Helper()
		var d string
		check(t, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", invID).Scan(&d))
		return d
	}
	createInvitation := func(invID, email string) string {
		t.Helper()
		tx, err := app.Begin(ctx)
		check(t, err)
		_, err = tx.Exec(ctx, `INSERT INTO app.invitations (id, team_id, created_by, email)
			VALUES ($1, gen_random_uuid(), gen_random_uuid(), $2)`, invID, email)
		if err == nil {
			err = enqueue(ctx, tx, invID)
		}
		if err != nil {
			check(t, tx.Rollback(ctx))
			t.Fatal(err)
		}
		check(t, tx.Commit(ctx))
		return deliveryIDFor(invID)
	}
	runUntil := func(transport mailworker.Transport, cond string, args ...any) {
		t.Helper()
		run, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- worker.Run(run, pool, transport, 2, 2*time.Second) }()
		defer func() {
			stop()
			check(t, <-done)
		}()
		for !matches(cond, args...) {
			time.Sleep(15 * time.Millisecond)
		}
	}

	verify, err := os.ReadFile("../jobs/verify.sql")
	check(t, err)
	assert(string(verify))

	const (
		active         = "044bd3a3-4f66-4776-868f-258e951ef287"
		revoked        = "f8106eae-a464-4341-b453-6148ab417382"
		expired        = "6a73beed-d798-47d1-8105-42ed3eeae3fc"
		lostWithin22h  = "7e5cd30f-cea4-4c33-9bbc-247cd68a0522"
		lostPast22h    = "8e5cd30f-cea4-4c33-9bbc-247cd68a0523"
		revokedAfter   = "9e5cd30f-cea4-4c33-9bbc-247cd68a0524"
		rejected422    = "ae5cd30f-cea4-4c33-9bbc-247cd68a0525"
		retry429And401 = "be5cd30f-cea4-4c33-9bbc-247cd68a0526"
		conflict409    = "ce5cd30f-cea4-4c33-9bbc-247cd68a0527"
		concurrent409  = "de5cd30f-cea4-4c33-9bbc-247cd68a0528"
		exhaustedID    = "ee5cd30f-cea4-4c33-9bbc-247cd68a0529"
		crashedTx1     = "fe5cd30f-cea4-4c33-9bbc-247cd68a0530"
		driftID        = "1e5cd30f-cea4-4c33-9bbc-247cd68a0531"
		zeroWinID      = "2e5cd30f-cea4-4c33-9bbc-247cd68a0532"
		rollbackID     = "3e5cd30f-cea4-4c33-9bbc-247cd68a0533"
	)

	exec("REVOKE INSERT (send_by) ON app.mail_deliveries FROM invitations_app")
	tx, err := app.Begin(ctx)
	check(t, err)
	_, err = tx.Exec(ctx, `INSERT INTO app.invitations (id, team_id, created_by, email)
		VALUES ($1, gen_random_uuid(), gen_random_uuid(), 'rollback@example.test')`, rollbackID)
	check(t, err)
	if err := enqueue(ctx, tx, rollbackID); err == nil {
		t.Fatal("expected enqueue failure without send_by INSERT privilege")
	}
	check(t, tx.Rollback(ctx))
	assert("SELECT NOT EXISTS(SELECT FROM app.invitations WHERE id=$1) AND NOT EXISTS(SELECT FROM app.mail_deliveries WHERE source_id=$1) AND NOT EXISTS(TABLE app.river_job)", rollbackID)
	exec("GRANT INSERT (send_by) ON app.mail_deliveries TO invitations_app")

	activeDelivery := createInvitation(active, "active@example.test")
	txDup, err := app.Begin(ctx)
	check(t, err)
	check(t, enqueue(ctx, txDup, active))
	check(t, txDup.Commit(ctx))
	assert("SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$1", active)
	assert("SELECT count(*)=1 FROM app.river_job WHERE queue='mail' AND kind=$1", mailenqueue.Kind)

	revokedDelivery := createInvitation(revoked, "revoked@example.test")
	expiredDelivery := createInvitation(expired, "expired@example.test")
	lostInWinDelivery := createInvitation(lostWithin22h, "lost-in@example.test")
	lostPastDelivery := createInvitation(lostPast22h, "lost-past@example.test")
	revokedAfterDelivery := createInvitation(revokedAfter, "revoked-after@example.test")
	rejectedDelivery := createInvitation(rejected422, "bad-422@example.test")
	retryDelivery := createInvitation(retry429And401, "retry@example.test")
	conflictDelivery := createInvitation(conflict409, "conflict@example.test")
	concurrentDelivery := createInvitation(concurrent409, "concurrent@example.test")
	exhaustedDelivery := createInvitation(exhaustedID, "exhausted@example.test")

	exec("REVOKE UPDATE (provider_message_id) ON app.mail_deliveries FROM invitations_worker")
	assert("SELECT NOT (" + string(verify) + ")")
	if err := worker.Run(ctx, pool, client, 1, time.Second); !errors.Is(err, platform.ErrAccess) {
		t.Fatalf("missing delivery update grant: %v", err)
	}
	exec("GRANT UPDATE (provider_message_id) ON app.mail_deliveries TO invitations_worker")
	exec("REVOKE SELECT ON app.invitation_mail_source FROM invitations_worker")
	if err := worker.Run(ctx, pool, client, 1, time.Second); !errors.Is(err, platform.ErrAccess) {
		t.Fatalf("missing mail source grant: %v", err)
	}
	exec("GRANT SELECT ON app.invitation_mail_source TO invitations_worker")

	exec("UPDATE app.river_job SET kind='unknown' WHERE args->>'delivery_id'=$1", activeDelivery)
	if err := worker.Run(ctx, pool, client, 1, time.Second); !errors.Is(err, platform.ErrUnknownKind) {
		t.Fatalf("unregistered retained kind: %v", err)
	}
	assert("SELECT bool_and(attempt=0) AND NOT EXISTS (TABLE app.river_leader) FROM app.river_job")
	exec("UPDATE app.river_job SET kind=$1 WHERE kind='unknown'", mailenqueue.Kind)

	exec("UPDATE app.invitations SET access_revoked=true WHERE id=$1", revoked)
	exec("UPDATE app.mail_deliveries SET send_by=now() WHERE delivery_id=$1", expiredDelivery)
	exec("UPDATE app.river_job SET max_attempts=1 WHERE args->>'delivery_id'=$1", exhaustedDelivery)

	mailSrv.QueueFor(lostInWinDelivery, mailtest.Action{DropAfterAccept: true})
	mailSrv.QueueFor(lostPastDelivery, mailtest.Action{DropAfterAccept: true})
	mailSrv.QueueFor(revokedAfterDelivery, mailtest.Action{DropAfterAccept: true})
	mailSrv.QueueFor(rejectedDelivery, mailtest.Action{Status: 422, ErrorName: "validation_error"})
	mailSrv.QueueFor(retryDelivery,
		mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"},
		mailtest.Action{Status: 401, ErrorName: "missing_api_key"},
	)
	mailSrv.QueueFor(conflictDelivery, mailtest.Action{Status: 409, ErrorName: "invalid_idempotent_request"})
	mailSrv.QueueFor(concurrentDelivery, mailtest.Action{Status: 409, ErrorName: "concurrent_idempotent_requests"})
	mailSrv.QueueFor(exhaustedDelivery, mailtest.Action{Status: 500, ErrorName: "application_error"})

	runUntil(client, `SELECT count(*)=11 FROM app.river_job WHERE attempt >= 1 AND state <> 'running'`)

	assert(`SELECT d.status='accepted' AND d.provider_name='resend' AND d.provider_message_id IS NOT NULL
		AND d.provider_replayed=false AND d.accepted_at IS NOT NULL AND d.finalized_at IS NOT NULL
		AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, activeDelivery)
	storedActive, ok := mailSrv.ByKey(activeDelivery)
	if !ok || len(storedActive.To) != 1 || storedActive.To[0] != "active@example.test" ||
		storedActive.Headers["X-Entity-Ref-ID"] != activeDelivery ||
		!strings.Contains(storedActive.Text, active) || !strings.Contains(storedActive.HTML, active) {
		t.Fatalf("unexpected active stored email: %+v", storedActive)
	}
	retrieved, err := client.Retrieve(ctx, storedActive.ID)
	check(t, err)
	if retrieved.ID != storedActive.ID || retrieved.LastEvent != "delivered" {
		t.Fatalf("unexpected retrieve status: %+v", retrieved)
	}

	assert(`SELECT d.status='cancelled' AND d.cancel_reason='revoked' AND d.finalized_at IS NOT NULL
		AND d.uncertain_since IS NULL AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, revokedDelivery)
	if _, sent := mailSrv.ByKey(revokedDelivery); sent {
		t.Fatal("revoked invitation contacted provider")
	}

	assert(`SELECT d.status='cancelled' AND d.cancel_reason='expired' AND d.finalized_at IS NOT NULL
		AND d.uncertain_since IS NULL AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, expiredDelivery)
	if _, sent := mailSrv.ByKey(expiredDelivery); sent {
		t.Fatal("expired invitation contacted provider")
	}

	assert(`SELECT d.status='failed_permanent' AND d.last_error_code='mail_rejected' AND d.finalized_at IS NOT NULL
		AND j.state='cancelled' AND j.attempt=1 AND j.errors[1]->>'error'='JobCancelError: mail_rejected'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, rejectedDelivery)

	assert(`SELECT d.status='needs_reconciliation' AND d.last_error_code='mail_conflict'
		AND j.state='cancelled' AND j.errors[1]->>'error'='JobCancelError: mail_conflict'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, conflictDelivery)

	assert(`SELECT d.status='retryable' AND d.uncertain_since IS NULL AND d.last_error_code='mail_rate_limited'
		AND j.state IN ('available','retryable') AND j.errors[1]->>'error'='mail_rate_limited'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, retryDelivery)

	assert(`SELECT d.status='uncertain' AND d.uncertain_since IS NOT NULL AND d.last_error_code='mail_unconfirmed'
		AND d.provider_message_id IS NULL AND j.state IN ('available','retryable') AND j.errors[1]->>'error'='mail_unconfirmed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, lostInWinDelivery)

	assert(`SELECT d.status='uncertain' AND d.uncertain_since IS NOT NULL AND d.last_error_code='mail_concurrent'
		AND j.state IN ('available','retryable') AND j.errors[1]->>'error'='mail_concurrent'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, concurrentDelivery)

	assert(`SELECT d.status='uncertain' AND d.uncertain_since IS NOT NULL
		AND j.state='discarded' AND j.attempt=1 AND j.max_attempts=1 AND j.errors[1]->>'error'='mail_unconfirmed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, exhaustedDelivery)

	exec("UPDATE app.mail_deliveries SET uncertain_since=now()-interval '23 hours' WHERE delivery_id=$1", lostPastDelivery)
	exec("UPDATE app.invitations SET access_revoked=true WHERE id=$1", revokedAfter)
	exec("UPDATE app.river_job SET state='available', scheduled_at=now() WHERE state IN ('available','retryable') AND finalized_at IS NULL")

	runUntil(client, `SELECT (SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1)
		AND (SELECT status='needs_reconciliation' FROM app.mail_deliveries WHERE delivery_id=$2)
		AND (SELECT status='needs_reconciliation' FROM app.mail_deliveries WHERE delivery_id=$3)
		AND (SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$4)
		AND (SELECT status='retryable' AND last_error_code='mail_auth_or_domain' FROM app.mail_deliveries WHERE delivery_id=$5)
		AND NOT EXISTS (SELECT FROM app.river_job WHERE state='running')`,
		lostInWinDelivery, lostPastDelivery, revokedAfterDelivery, concurrentDelivery, retryDelivery)

	assert(`SELECT d.status='accepted' AND d.provider_replayed=true AND d.attempt_count=2
		AND d.provider_message_id IS NOT NULL AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, lostInWinDelivery)

	assert(`SELECT d.status='needs_reconciliation' AND d.last_error_code='mail_reconciliation_required'
		AND d.provider_message_id IS NULL AND d.attempt_count=1
		AND j.state='cancelled' AND j.errors[2]->>'error'='JobCancelError: mail_reconciliation_required'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, lostPastDelivery)

	assert(`SELECT d.status='needs_reconciliation' AND d.last_error_code='mail_revoked_after_uncertain'
		AND d.provider_message_id IS NULL AND d.attempt_count=1
		AND j.state='cancelled' AND j.errors[2]->>'error'='JobCancelError: mail_revoked_after_uncertain'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, revokedAfterDelivery)

	assert(`SELECT d.status='accepted' AND d.attempt_count=2 AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, concurrentDelivery)

	assert(`SELECT uncertain_since IS NULL AND last_error_code='mail_auth_or_domain'
		FROM app.mail_deliveries WHERE delivery_id=$1`, retryDelivery)
	exec("UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", retryDelivery)
	runUntil(client, `SELECT status='accepted' AND attempt_count=3 FROM app.mail_deliveries WHERE delivery_id=$1`, retryDelivery)

	crashedDelivery := createInvitation(crashedTx1, "crashed@example.test")
	crashedRendered, err := worker.RenderInvitation(1, crashedTx1)
	check(t, err)
	crashedHash := mailworker.RequestHash(mailworker.ProviderRequest{
		IdempotencyKey: crashedDelivery,
		To:             "crashed@example.test",
		Subject:        crashedRendered.Subject,
		Text:           crashedRendered.Text,
		HTML:           crashedRendered.HTML,
		ReferenceID:    crashedDelivery,
		TemplateTag:    "invitation_v1",
	})
	exec(`UPDATE app.mail_deliveries
		SET status='dispatching', active_attempt_id=$2, attempt_count=1,
			first_attempted_at=now()-interval '2 minutes', last_attempted_at=now()-interval '2 minutes',
			request_sha256=$3
		WHERE delivery_id=$1`, crashedDelivery, uuid.NewString(), crashedHash[:])
	runUntil(client, `SELECT status='accepted' AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$1`, crashedDelivery)

	driftDelivery := createInvitation(driftID, "drift@example.test")
	badHash := sha256.Sum256([]byte("different-earlier-payload"))
	exec(`UPDATE app.mail_deliveries
		SET status='uncertain', uncertain_since=now()-interval '1 minute', attempt_count=1,
			first_attempted_at=now()-interval '1 minute', last_attempted_at=now()-interval '1 minute',
			request_sha256=$2
		WHERE delivery_id=$1`, driftDelivery, badHash[:])
	callsBeforeDrift := mailSrv.Calls()
	runUntil(client, `SELECT status='needs_reconciliation' AND last_error_code='mail_conflict' FROM app.mail_deliveries WHERE delivery_id=$1`, driftDelivery)
	if mailSrv.Calls() != callsBeforeDrift {
		t.Fatal("payload drift contacted provider")
	}

	zeroDelivery := createInvitation(zeroWinID, "zerowin@example.test")
	mailSrv.QueueFor(zeroDelivery, mailtest.Action{DropAfterAccept: true})
	callsBeforeZero := mailSrv.Calls()
	runUntil(zeroWindowTransport{inner: client}, `SELECT status='needs_reconciliation' AND last_error_code='mail_reconciliation_required' FROM app.mail_deliveries WHERE delivery_id=$1`, zeroDelivery)
	if mailSrv.Calls() != callsBeforeZero+1 {
		t.Fatalf("zero-window transport made %d calls, want 1", mailSrv.Calls()-callsBeforeZero)
	}

	exec("UPDATE app.invitations SET access_revoked=false WHERE id=$1", revoked)
	exec("UPDATE app.river_job SET finalized_at=now()-interval '30 days' WHERE state IN ('discarded','cancelled')")
	exec(`INSERT INTO app.river_job (kind,queue,args,max_attempts)
		VALUES ($1,'mail',jsonb_build_object('delivery_id',$2::text),1)`, mailenqueue.Kind, revokedDelivery)
	run, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	cfg := pool.Config()
	cfg.ConnConfig.Tracer = &stopAfterCompletion{stop}
	interrupted, err := pgxpool.NewWithConfig(run, cfg)
	check(t, err)
	defer interrupted.Close()
	check(t, worker.Run(run, interrupted, client, 1, time.Second))
	assert(`SELECT state='available' AND attempt=0 AND cardinality(attempted_by)=1
		AND coalesce(cardinality(errors),0)=0 FROM app.river_job WHERE id=(SELECT max(id) FROM app.river_job)`)
	runUntil(client, `SELECT state='completed' FROM app.river_job WHERE id=(SELECT max(id) FROM app.river_job)`)
	assert(`SELECT status='cancelled' AND cancel_reason='revoked' FROM app.mail_deliveries WHERE delivery_id=$1`, revokedDelivery)
	assert(`SELECT state='discarded' FROM app.river_job WHERE args->>'delivery_id'=$1`, exhaustedDelivery)
	assert(`SELECT NOT EXISTS (
		SELECT FROM app.river_job, unnest(errors) AS e
		WHERE e::text LIKE '%@example.test%' OR e::text LIKE '%` + mailSrv.APIKey + `%'
	)`)

	const fencedID = "4e5cd30f-cea4-4c33-9bbc-247cd68a0534"
	fencedDelivery := createInvitation(fencedID, "fenced@example.test")
	started := make(chan struct{})
	release := make(chan struct{})
	mailSrv.QueueFor(fencedDelivery, mailtest.Action{Started: started, Block: release})
	runFence, stopFence := context.WithCancel(ctx)
	fenceDone := make(chan error, 1)
	go func() { fenceDone <- worker.Run(runFence, pool, client, 2, 2*time.Second) }()
	<-started
	newAttempt := uuid.NewString()
	exec(`UPDATE app.mail_deliveries SET active_attempt_id=$2 WHERE delivery_id=$1`, fencedDelivery, newAttempt)
	close(release)
	for !matches(`SELECT state IN ('available','retryable') AND attempt=1 AND errors[1]->>'error'='mail_unconfirmed'
		FROM app.river_job WHERE args->>'delivery_id'=$1`, fencedDelivery) {
		time.Sleep(15 * time.Millisecond)
	}
	stopFence()
	check(t, <-fenceDone)
	assert(`SELECT status='dispatching' AND active_attempt_id=$2 AND provider_message_id IS NULL
		FROM app.mail_deliveries WHERE delivery_id=$1`, fencedDelivery, newAttempt)
	exec("UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", fencedDelivery)
	runUntil(client, `SELECT status='accepted' AND provider_replayed=true AND attempt_count=2
		FROM app.mail_deliveries WHERE delivery_id=$1`, fencedDelivery)

	const (
		uncertainThen422 = "5e5cd30f-cea4-4c33-9bbc-247cd68a0535"
		invalid200ID     = "6e5cd30f-cea4-4c33-9bbc-247cd68a0536"
		renderFailID     = "7e5cd30f-cea4-4c33-9bbc-247cd68a0537"
		expiredAfterID   = "8e5cd30f-cea4-4c33-9bbc-247cd68a0538"
	)
	u422Delivery := createInvitation(uncertainThen422, "u422@example.test")
	inv200Delivery := createInvitation(invalid200ID, "inv200@example.test")
	renderDelivery := createInvitation(renderFailID, "render@example.test")
	expAfterDelivery := createInvitation(expiredAfterID, "exp-after@example.test")

	exec("UPDATE app.mail_deliveries SET template_version=99 WHERE delivery_id=$1", renderDelivery)
	mailSrv.QueueFor(u422Delivery,
		mailtest.Action{DropAfterAccept: true},
		mailtest.Action{Status: 422, ErrorName: "validation_error"},
	)
	mailSrv.QueueFor(inv200Delivery, mailtest.Action{InvalidJSON200: true})
	mailSrv.QueueFor(expAfterDelivery, mailtest.Action{DropAfterAccept: true})

	runUntil(client, `SELECT (SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$1)
		AND (SELECT status='uncertain' AND last_error_code='mail_invalid_reply' FROM app.mail_deliveries WHERE delivery_id=$2)
		AND (SELECT status='failed_permanent' AND last_error_code='mail_render_failed' FROM app.mail_deliveries WHERE delivery_id=$3)
		AND (SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$4)
		AND NOT EXISTS (SELECT FROM app.river_job WHERE state='running')`,
		u422Delivery, inv200Delivery, renderDelivery, expAfterDelivery)

	exec("UPDATE app.mail_deliveries SET send_by=now() WHERE delivery_id=$1", expAfterDelivery)
	exec("UPDATE app.river_job SET state='available', scheduled_at=now() WHERE state IN ('available','retryable') AND finalized_at IS NULL")

	runUntil(client, `SELECT (SELECT status='needs_reconciliation' AND last_error_code='mail_reconciliation_required' FROM app.mail_deliveries WHERE delivery_id=$1)
		AND (SELECT status='accepted' AND provider_replayed=true AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$2)
		AND (SELECT status='needs_reconciliation' AND last_error_code='mail_reconciliation_required' FROM app.mail_deliveries WHERE delivery_id=$3)
		AND NOT EXISTS (SELECT FROM app.river_job WHERE state='running')`,
		u422Delivery, inv200Delivery, expAfterDelivery)

	assert(`SELECT state='cancelled' AND errors[2]->>'error'='JobCancelError: mail_reconciliation_required'
		FROM app.river_job WHERE args->>'delivery_id'=$1`, u422Delivery)
	assert(`SELECT state='cancelled' AND errors[1]->>'error'='JobCancelError: mail_render_failed'
		FROM app.river_job WHERE args->>'delivery_id'=$1`, renderDelivery)
	assert(`SELECT state='cancelled' AND errors[2]->>'error'='JobCancelError: mail_reconciliation_required'
		FROM app.river_job WHERE args->>'delivery_id'=$1`, expAfterDelivery)
}
