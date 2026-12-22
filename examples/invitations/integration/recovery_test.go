//go:build integration

package integration_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/zeromicro/go-zero/core/logx/logtest"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/examples/invitations/jobs/producer"
	"example.com/backend/examples/invitations/jobs/worker"
	platform "example.com/backend/internal/platform/jobs"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/pgtest"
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

type queryHook struct {
	startMatch string
	endMatch   string
	startOnce  sync.Once
	endOnce    sync.Once
	onStart    func()
	onEnd      func()
}

func (h *queryHook) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if h.startMatch != "" && strings.Contains(q.SQL, h.startMatch) && h.onStart != nil {
		h.startOnce.Do(h.onStart)
	}
	if h.endMatch != "" && strings.Contains(q.SQL, h.endMatch) {
		return context.WithValue(ctx, h, true)
	}
	return ctx
}

func (h *queryHook) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryEndData) {
	if ctx.Value(h) == true && q.Err == nil && h.onEnd != nil {
		h.endOnce.Do(h.onEnd)
	}
}

type brokenOutboundTransport struct {
	out mailworker.Outbound
}

func (brokenOutboundTransport) DedupeScope() string              { return "broken|https://broken.test|acct" }
func (brokenOutboundTransport) IdempotencyWindow() time.Duration { return time.Hour }
func (b brokenOutboundTransport) Prepare(mailworker.ProviderRequest) (mailworker.Outbound, error) {
	return b.out, nil
}

type zeroWindowTransport struct {
	inner mailworker.Transport
}

func (zeroWindowTransport) DedupeScope() string { return "" }

func (zeroWindowTransport) IdempotencyWindow() time.Duration { return 0 }

func (z zeroWindowTransport) Prepare(req mailworker.ProviderRequest) (mailworker.Outbound, error) {
	return z.inner.Prepare(req)
}

func TestInvitationDispatch(t *testing.T) {
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../jobs")
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("invitations"))
	check(t, err)
	defer admin.Close(t.Context())
	jobsVerify, err := os.ReadFile("../jobs/verify.sql")
	check(t, err)
	expect(t, admin, string(jobsVerify))
	mutTx, err := admin.Begin(ctx)
	check(t, err)
	_, err = mutTx.Exec(ctx, "CREATE TABLE app.outbox_publication (job_id bigint)")
	check(t, err)
	var jobsVerifyWithOutbox bool
	check(t, mutTx.QueryRow(ctx, string(jobsVerify)).Scan(&jobsVerifyWithOutbox))
	check(t, mutTx.Rollback(ctx))
	if jobsVerifyWithOutbox {
		t.Fatal("jobs/verify.sql passed while app.outbox_publication existed")
	}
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
	const opRef = "0123456789abcdef"
	logs := logtest.NewCollector(t)
	createInvitationWithCtx := func(enqueueCtx context.Context, invID, email string) string {
		t.Helper()
		tx, err := app.Begin(ctx)
		check(t, err)
		_, err = tx.Exec(ctx, `INSERT INTO app.invitations (id, team_id, created_by, email)
			VALUES ($1, gen_random_uuid(), gen_random_uuid(), $2)`, invID, email)
		if err == nil {
			err = enqueue(enqueueCtx, tx, invID)
		}
		if err != nil {
			check(t, tx.Rollback(ctx))
			t.Fatal(err)
		}
		check(t, tx.Commit(ctx))
		return deliveryIDFor(invID)
	}
	createInvitation := func(invID, email string) string {
		t.Helper()
		return createInvitationWithCtx(ctx, invID, email)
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

	activeDelivery := createInvitationWithCtx(local.WithOperationRef(ctx, opRef), active, "active@example.test")
	assert(`SELECT metadata->>'op_ref'=$1 FROM app.river_job WHERE args->>'delivery_id'=$2`, opRef, activeDelivery)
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
	crashedRendered, err := prepare.RenderInvitation(1, crashedTx1)
	check(t, err)
	crashedOut, err := client.Prepare(mailworker.ProviderRequest{
		IdempotencyKey: crashedDelivery,
		To:             "crashed@example.test",
		Subject:        crashedRendered.Subject,
		Text:           crashedRendered.Text,
		HTML:           crashedRendered.HTML,
		ReferenceID:    crashedDelivery,
		TemplateTag:    "invitation_v1",
	})
	check(t, err)
	exec(`UPDATE app.mail_deliveries
		SET status='dispatching', active_attempt_id=$2, attempt_count=1,
			first_attempted_at=now()-interval '2 minutes', last_attempted_at=now()-interval '2 minutes',
			dedupe_scope=$3, request_sha256=$4
		WHERE delivery_id=$1`, crashedDelivery, uuid.NewString(), client.DedupeScope(), crashedOut.RequestSHA256[:])
	runUntil(client, `SELECT status='accepted' AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$1`, crashedDelivery)

	driftDelivery := createInvitation(driftID, "drift@example.test")
	badHash := sha256.Sum256([]byte("different-earlier-payload"))
	exec(`UPDATE app.mail_deliveries
		SET status='uncertain', uncertain_since=now()-interval '1 minute', attempt_count=1,
			first_attempted_at=now()-interval '1 minute', last_attempted_at=now()-interval '1 minute',
			dedupe_scope=$2, request_sha256=$3
		WHERE delivery_id=$1`, driftDelivery, client.DedupeScope(), badHash[:])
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
	if !strings.Contains(logs.String(), `"op_ref":"`+opRef+`"`) || !strings.Contains(logs.String(), `"job_id":`) {
		t.Fatalf("missing correlated op_ref or job_id in river attempt logs: %s", logs.String())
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

	const (
		restartFromID    = "9e5cd30f-cea4-4c33-9bbc-247cd68a0539"
		restartReplyToID = "ae5cd30f-cea4-4c33-9bbc-247cd68a0540"
		restartServerID  = "be5cd30f-cea4-4c33-9bbc-247cd68a0541"
		restartAccountID = "de5cd30f-cea4-4c33-9bbc-247cd68a0543"
		restartRotatedID = "ee5cd30f-cea4-4c33-9bbc-247cd68a0544"
		lockExpirePreID  = "ce5cd30f-cea4-4c33-9bbc-247cd68a0542"
	)
	restartFromDel := createInvitation(restartFromID, "restart-from@example.test")
	restartReplyToDel := createInvitation(restartReplyToID, "restart-replyto@example.test")
	restartServerDel := createInvitation(restartServerID, "restart-server@example.test")
	restartAccountDel := createInvitation(restartAccountID, "restart-account@example.test")
	restartRotatedDel := createInvitation(restartRotatedID, "restart-rotated@example.test")
	mailSrv.QueueFor(restartFromDel, mailtest.Action{DropAfterAccept: true})
	mailSrv.QueueFor(restartReplyToDel, mailtest.Action{DropAfterAccept: true})
	mailSrv.QueueFor(restartServerDel, mailtest.Action{DropAfterAccept: true})
	mailSrv.QueueFor(restartAccountDel, mailtest.Action{DropAfterAccept: true})
	mailSrv.QueueFor(restartRotatedDel, mailtest.Action{DropAfterAccept: true})
	runUntil(client, `SELECT (SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$1)
		AND (SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$2)
		AND (SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$3)
		AND (SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$4)
		AND (SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$5)
		AND NOT EXISTS (SELECT FROM app.river_job WHERE state='running')`,
		restartFromDel, restartReplyToDel, restartServerDel, restartAccountDel, restartRotatedDel)

	exec("UPDATE app.river_job SET state='scheduled', scheduled_at=now()+interval '1 hour' WHERE state IN ('available','retryable') AND finalized_at IS NULL")

	changedFromClient, err := resend.New(mailSrv.Config("Changed <other@example.test>"))
	check(t, err)
	callsBeforeFrom := mailSrv.Calls()
	exec("UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", restartFromDel)
	runUntil(changedFromClient, `SELECT state IN ('cancelled','completed') FROM app.river_job WHERE args->>'delivery_id'=$1`, restartFromDel)
	if mailSrv.Calls() != callsBeforeFrom {
		t.Fatalf("changed From made %d unexpected HTTP calls", mailSrv.Calls()-callsBeforeFrom)
	}
	assert(`SELECT status='needs_reconciliation' AND last_error_code='mail_conflict' FROM app.mail_deliveries WHERE delivery_id=$1`, restartFromDel)

	replyToCfg := mailSrv.Config("Invitations <no-reply@example.test>")
	replyToCfg.ReplyTo = "replies@example.test"
	changedReplyToClient, err := resend.New(replyToCfg)
	check(t, err)
	callsBeforeReplyTo := mailSrv.Calls()
	exec("UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", restartReplyToDel)
	runUntil(changedReplyToClient, `SELECT state IN ('cancelled','completed') FROM app.river_job WHERE args->>'delivery_id'=$1`, restartReplyToDel)
	if mailSrv.Calls() != callsBeforeReplyTo {
		t.Fatalf("changed ReplyTo made %d unexpected HTTP calls", mailSrv.Calls()-callsBeforeReplyTo)
	}
	assert(`SELECT status='needs_reconciliation' AND last_error_code='mail_conflict' FROM app.mail_deliveries WHERE delivery_id=$1`, restartReplyToDel)

	mailSrv2 := mailtest.Start(t)
	otherServerClient, err := resend.New(mailSrv2.Config("Invitations <no-reply@example.test>"))
	check(t, err)
	exec("UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", restartServerDel)
	runUntil(otherServerClient, `SELECT state IN ('cancelled','completed') FROM app.river_job WHERE args->>'delivery_id'=$1`, restartServerDel)
	if mailSrv2.Calls() != 0 {
		t.Fatalf("second provider server received %d calls, want 0", mailSrv2.Calls())
	}
	assert(`SELECT status='needs_reconciliation' AND last_error_code='mail_reconciliation_required' FROM app.mail_deliveries WHERE delivery_id=$1`, restartServerDel)

	otherAcctCfg := mailSrv.Config("Invitations <no-reply@example.test>")
	otherAcctCfg.AccountID = "different-account"
	otherAcctClient, err := resend.New(otherAcctCfg)
	check(t, err)
	callsBeforeAcct := mailSrv.Calls()
	exec("UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", restartAccountDel)
	runUntil(otherAcctClient, `SELECT state IN ('cancelled','completed') FROM app.river_job WHERE args->>'delivery_id'=$1`, restartAccountDel)
	if mailSrv.Calls() != callsBeforeAcct {
		t.Fatalf("changed AccountID made %d unexpected HTTP calls", mailSrv.Calls()-callsBeforeAcct)
	}
	assert(`SELECT status='needs_reconciliation' AND last_error_code='mail_reconciliation_required' FROM app.mail_deliveries WHERE delivery_id=$1`, restartAccountDel)

	storedRotatedBefore, ok := mailSrv.ByKey(restartRotatedDel)
	if !ok {
		t.Fatal("expected provider to have accepted restartRotatedDel before drop")
	}
	rotatedKey := mailSrv.RotateAPIKey(t)
	rotatedClient, err := resend.New(mailSrv.Config("Invitations <no-reply@example.test>"))
	check(t, err)
	exec("UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", restartRotatedDel)
	runUntil(rotatedClient, `SELECT status='accepted' AND provider_replayed=true AND attempt_count=2
		AND provider_message_id=$2 FROM app.mail_deliveries WHERE delivery_id=$1`,
		restartRotatedDel, storedRotatedBefore.ID)
	assert(`SELECT NOT EXISTS (
		SELECT FROM app.river_job, unnest(errors) AS e
		WHERE e::text LIKE '%` + rotatedKey + `%'
	)`)
	client = rotatedClient

	runHooked := func(hook *queryHook, cond string, args ...any) {
		t.Helper()
		run, stop := context.WithCancel(ctx)
		cfg := pool.Config()
		cfg.ConnConfig.Tracer = hook
		hookPool, err := pgxpool.NewWithConfig(run, cfg)
		check(t, err)
		defer hookPool.Close()
		done := make(chan error, 1)
		go func() { done <- worker.Run(run, hookPool, client, 1, 2*time.Second) }()
		defer func() {
			stop()
			check(t, <-done)
		}()
		for !matches(cond, args...) {
			time.Sleep(15 * time.Millisecond)
		}
	}

	lockConn, err := pgx.Connect(ctx, cluster.AdminDSN("invitations"))
	check(t, err)
	defer lockConn.Close(t.Context())
	var hookErrMu sync.Mutex
	var hookErr error
	recordHookErr := func(err error) {
		if err == nil {
			return
		}
		hookErrMu.Lock()
		if hookErr == nil {
			hookErr = err
		}
		hookErrMu.Unlock()
	}
	checkHookErr := func() {
		t.Helper()
		hookErrMu.Lock()
		err := hookErr
		hookErr = nil
		hookErrMu.Unlock()
		check(t, err)
	}
	testInvitation := uuid.NewString()
	testDelivery := createInvitation(testInvitation, "race@example.test")
	runHooked(&queryHook{startMatch: "dedupe_scope, request_sha256", onStart: func() {
		_, err := lockConn.Exec(ctx, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", testInvitation)
		recordHookErr(err)
	}}, `SELECT state IN ('completed','cancelled') FROM app.river_job WHERE args->>'delivery_id'=$1`, testDelivery)
	checkHookErr()
	assert("SELECT access_revoked FROM app.invitations WHERE id=$1", testInvitation)
	if _, sent := mailSrv.ByKey(testDelivery); sent {
		t.Fatal("provider accepted invitation revoked before delivery row lock")
	}
	waitUntilClock := func(query string, arg any) {
		for {
			var passed bool
			if err := lockConn.QueryRow(ctx, query, arg).Scan(&passed); err != nil {
				recordHookErr(err)
				return
			}
			if passed {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	lockExpirePreDel := createInvitation(lockExpirePreID, "lock-expire-pre@example.test")
	callsBeforeLockExp := mailSrv.Calls()
	preReached := false
	runHooked(&queryHook{
		startMatch: "dedupe_scope, request_sha256",
		endMatch:   "dedupe_scope, request_sha256",
		onStart: func() {
			_, err := lockConn.Exec(ctx, "UPDATE app.mail_deliveries SET send_by=clock_timestamp()+interval '400 milliseconds' WHERE delivery_id=$1", lockExpirePreDel)
			recordHookErr(err)
		},
		onEnd: func() {
			preReached = true
			waitUntilClock("SELECT clock_timestamp() >= send_by + interval '20 milliseconds' FROM app.mail_deliveries WHERE delivery_id=$1", lockExpirePreDel)
		},
	}, `SELECT state IN ('completed','cancelled') FROM app.river_job WHERE args->>'delivery_id'=$1`, lockExpirePreDel)
	checkHookErr()
	if !preReached {
		t.Fatal("pre-send expiry test did not reach Prepare before send_by")
	}
	if mailSrv.Calls() != callsBeforeLockExp {
		t.Fatalf("expired delivery during Prepare made %d HTTP calls, want 0", mailSrv.Calls()-callsBeforeLockExp)
	}
	assert(`SELECT d.status='cancelled' AND d.cancel_reason='expired' AND d.attempt_count=0
		AND j.state='completed' AND j.attempt=1
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, lockExpirePreDel)

	const (
		lockExpireUncID = "fe5cd30f-cea4-4c33-9bbc-247cd68a0545"
		lockWindowUncID = "0e5cd30f-cea4-4c33-9bbc-247cd68a0546"
		lockRowExpID    = "1f5cd30f-cea4-4c33-9bbc-247cd68a0547"
		unc429ID        = "2f5cd30f-cea4-4c33-9bbc-247cd68a0548"
		nilSendID       = "3f5cd30f-cea4-4c33-9bbc-247cd68a0549"
		zeroHashID      = "4f5cd30f-cea4-4c33-9bbc-247cd68a0550"
	)
	lockExpireUncDel := createInvitation(lockExpireUncID, "lock-expire-unc@example.test")
	mailSrv.QueueFor(lockExpireUncDel, mailtest.Action{DropAfterAccept: true})
	runUntil(client, `SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$1`, lockExpireUncDel)

	exec("UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", lockExpireUncDel)
	callsBeforeUncExp := mailSrv.Calls()
	uncExpReached := false
	runHooked(&queryHook{
		startMatch: "dedupe_scope, request_sha256",
		endMatch:   "dedupe_scope, request_sha256",
		onStart: func() {
			_, err := lockConn.Exec(ctx, "UPDATE app.mail_deliveries SET send_by=clock_timestamp()+interval '400 milliseconds' WHERE delivery_id=$1", lockExpireUncDel)
			recordHookErr(err)
		},
		onEnd: func() {
			uncExpReached = true
			waitUntilClock("SELECT clock_timestamp() >= send_by + interval '20 milliseconds' FROM app.mail_deliveries WHERE delivery_id=$1", lockExpireUncDel)
		},
	}, `SELECT state IN ('completed','cancelled') FROM app.river_job WHERE args->>'delivery_id'=$1`, lockExpireUncDel)
	checkHookErr()
	if !uncExpReached {
		t.Fatal("uncertain send_by expiry test did not reach Prepare before send_by")
	}
	if mailSrv.Calls() != callsBeforeUncExp {
		t.Fatalf("uncertain delivery crossing send_by during Prepare made %d HTTP calls, want 0", mailSrv.Calls()-callsBeforeUncExp)
	}
	assert(`SELECT d.status='needs_reconciliation' AND d.last_error_code='mail_reconciliation_required'
		AND d.attempt_count=1 AND j.state='cancelled' AND j.attempt=2
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, lockExpireUncDel)

	lockWindowUncDel := createInvitation(lockWindowUncID, "lock-window-unc@example.test")
	mailSrv.QueueFor(lockWindowUncDel, mailtest.Action{DropAfterAccept: true})
	runUntil(client, `SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$1`, lockWindowUncDel)

	exec("UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", lockWindowUncDel)
	callsBeforeWinExp := mailSrv.Calls()
	winReached := false
	runHooked(&queryHook{
		startMatch: "dedupe_scope, request_sha256",
		endMatch:   "dedupe_scope, request_sha256",
		onStart: func() {
			_, err := lockConn.Exec(ctx, "UPDATE app.mail_deliveries SET uncertain_since=clock_timestamp()-interval '22 hours'+interval '400 milliseconds' WHERE delivery_id=$1", lockWindowUncDel)
			recordHookErr(err)
		},
		onEnd: func() {
			winReached = true
			waitUntilClock("SELECT clock_timestamp() >= uncertain_since + interval '22 hours 20 milliseconds' FROM app.mail_deliveries WHERE delivery_id=$1", lockWindowUncDel)
		},
	}, `SELECT state IN ('completed','cancelled') FROM app.river_job WHERE args->>'delivery_id'=$1`, lockWindowUncDel)
	checkHookErr()
	if !winReached {
		t.Fatal("uncertain idempotency window expiry test did not reach Prepare before window")
	}
	if mailSrv.Calls() != callsBeforeWinExp {
		t.Fatalf("uncertain delivery crossing idempotency window during Prepare made %d HTTP calls, want 0", mailSrv.Calls()-callsBeforeWinExp)
	}
	assert(`SELECT d.status='needs_reconciliation' AND d.last_error_code='mail_reconciliation_required'
		AND d.attempt_count=1 AND j.state='cancelled' AND j.attempt=2
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, lockWindowUncDel)

	lockRowExpDel := createInvitation(lockRowExpID, "lock-row-exp@example.test")
	lockTx, err := lockConn.Begin(ctx)
	check(t, err)
	var lockedID string
	check(t, lockTx.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE delivery_id=$1 FOR UPDATE", lockRowExpDel).Scan(&lockedID))
	rowQueryStarted := make(chan struct{})
	lockReleaseDone := make(chan error, 1)
	go func() {
		<-rowQueryStarted
		if _, err := lockTx.Exec(ctx, "UPDATE app.mail_deliveries SET send_by=clock_timestamp()+interval '15 milliseconds' WHERE delivery_id=$1", lockRowExpDel); err != nil {
			lockReleaseDone <- err
			return
		}
		for {
			var passed bool
			if err := lockTx.QueryRow(ctx, "SELECT clock_timestamp() >= send_by + interval '5 milliseconds' FROM app.mail_deliveries WHERE delivery_id=$1", lockRowExpDel).Scan(&passed); err != nil {
				lockReleaseDone <- err
				return
			}
			if passed {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		lockReleaseDone <- lockTx.Commit(ctx)
	}()
	callsBeforeRowExp := mailSrv.Calls()
	runHooked(&queryHook{
		startMatch: "dedupe_scope, request_sha256",
		onStart:    func() { close(rowQueryStarted) },
	}, `SELECT state IN ('completed','cancelled') FROM app.river_job WHERE args->>'delivery_id'=$1`, lockRowExpDel)
	check(t, <-lockReleaseDone)
	if mailSrv.Calls() != callsBeforeRowExp {
		t.Fatalf("delivery crossing send_by during mail_deliveries FOR UPDATE wait made %d HTTP calls, want 0", mailSrv.Calls()-callsBeforeRowExp)
	}
	assert(`SELECT d.status='cancelled' AND d.cancel_reason='expired' AND d.attempt_count=0 AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, lockRowExpDel)

	unc429Del := createInvitation(unc429ID, "unc-429@example.test")
	mailSrv.QueueFor(unc429Del,
		mailtest.Action{DropAfterAccept: true},
		mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"},
	)
	runUntil(client, `SELECT status='uncertain' AND uncertain_since IS NOT NULL FROM app.mail_deliveries WHERE delivery_id=$1`, unc429Del)
	exec("UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", unc429Del)
	runUntil(client, `SELECT status='uncertain' AND uncertain_since IS NOT NULL AND last_error_code='mail_rate_limited'
		AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$1`, unc429Del)
	exec("UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", unc429Del)
	runUntil(client, `SELECT status='accepted' AND provider_replayed=true AND attempt_count=3
		FROM app.mail_deliveries WHERE delivery_id=$1`, unc429Del)

	nilSendDel := createInvitation(nilSendID, "nil-send@example.test")
	runUntil(brokenOutboundTransport{out: mailworker.Outbound{RequestSHA256: sha256.Sum256([]byte("x"))}},
		`SELECT status='failed_permanent' AND last_error_code='mail_render_failed' AND attempt_count=0
			FROM app.mail_deliveries WHERE delivery_id=$1`, nilSendDel)

	zeroHashDel := createInvitation(zeroHashID, "zero-hash@example.test")
	runUntil(brokenOutboundTransport{out: mailworker.Outbound{Send: func(context.Context) (mailworker.SendResult, error) {
		return mailworker.SendResult{}, errors.New("must not send")
	}}}, `SELECT status='failed_permanent' AND last_error_code='mail_render_failed' AND attempt_count=0
		FROM app.mail_deliveries WHERE delivery_id=$1`, zeroHashDel)

	t.Run("riverAttemptSpanContinuedByMailSend", func(t *testing.T) {
		rec := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
		prev := otel.GetTracerProvider()
		otel.SetTracerProvider(tp)
		t.Cleanup(func() {
			otel.SetTracerProvider(prev)
			_ = tp.Shutdown(context.Background())
		})
		const tracedID = "5f5cd30f-cea4-4c33-9bbc-247cd68a0551"
		reqCtx, reqSpan := tp.Tracer("test").Start(local.WithOperationRef(ctx, opRef), "create.invitation")
		tracedDel := createInvitationWithCtx(reqCtx, tracedID, "traced@example.test")
		reqSpan.End()
		mailSrv.QueueFor(tracedDel, mailtest.Action{DropAfterAccept: true})

		rec.Reset()
		runUntil(client, `SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$1`, tracedDel)
		var attempt1, mail1 sdktrace.ReadOnlySpan
		for _, s := range rec.Ended() {
			switch s.Name() {
			case "river.attempt":
				attempt1 = s
			case "mail.send":
				mail1 = s
			}
		}
		if attempt1 == nil || mail1 == nil {
			t.Fatalf("attempt 1 missing spans: river.attempt=%v mail.send=%v", attempt1 != nil, mail1 != nil)
		}
		if mail1.SpanContext().TraceID() != attempt1.SpanContext().TraceID() ||
			mail1.Parent().SpanID() != attempt1.SpanContext().SpanID() ||
			attempt1.SpanContext().TraceID() != reqSpan.SpanContext().TraceID() {
			t.Fatalf("attempt 1 span mismatch: req=%s river=%s mail=%s mailParent=%s",
				reqSpan.SpanContext().TraceID(), attempt1.SpanContext().TraceID(),
				mail1.SpanContext().TraceID(), mail1.Parent().SpanID())
		}

		rec.Reset()
		exec("UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", tracedDel)
		runUntil(client, `SELECT status='accepted' AND provider_replayed=true FROM app.mail_deliveries WHERE delivery_id=$1`, tracedDel)
		var attempt2, mail2 sdktrace.ReadOnlySpan
		for _, s := range rec.Ended() {
			switch s.Name() {
			case "river.attempt":
				attempt2 = s
			case "mail.send":
				mail2 = s
			}
		}
		if attempt2 == nil || mail2 == nil {
			t.Fatalf("attempt 2 missing spans: river.attempt=%v mail.send=%v", attempt2 != nil, mail2 != nil)
		}
		if mail2.SpanContext().TraceID() != attempt2.SpanContext().TraceID() ||
			mail2.Parent().SpanID() != attempt2.SpanContext().SpanID() ||
			len(mail2.Links()) != 0 {
			t.Fatalf("attempt 2 mail.send did not continue river.attempt: river=%s mail=%s mailParent=%s links=%d",
				attempt2.SpanContext().TraceID(), mail2.SpanContext().TraceID(),
				mail2.Parent().SpanID(), len(mail2.Links()))
		}
	})

	t.Run("insertTxMetadata", func(t *testing.T) {
		inserter, err := jobenqueue.NewInserter()
		check(t, err)
		tp := sdktrace.NewTracerProvider()
		t.Cleanup(func() {
			if err := tp.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		})
		insertCtx, span := tp.Tracer("test").Start(local.WithOperationRef(ctx, opRef), "enqueue")
		defer span.End()

		const existingTP = "00-11111111111111111111111111111111-1111111111111111-01"
		const metaID = "c8d8b0ab-4f58-4a38-9c6e-91c2a50d7e11"
		tx, err := app.Begin(ctx)
		check(t, err)
		res, err := inserter.InsertTx(insertCtx, tx, mailenqueue.Args{DeliveryID: metaID}, &river.InsertOpts{
			Queue:    mailenqueue.Queue,
			Metadata: []byte(`{"sequence":9007199254740993,"nested":{"count":9007199254740993,"u64":18446744073709551615,"tag":"preserve"},"traceparent":"` + existingTP + `"}`),
		})
		if err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
		check(t, tx.Commit(ctx))

		var gotSeq, gotNestedCount, gotNestedU64, gotNestedTag, gotTP, gotOpRef string
		check(t, admin.QueryRow(ctx, `SELECT metadata->>'sequence', metadata->'nested'->>'count',
			metadata->'nested'->>'u64', metadata->'nested'->>'tag',
			metadata->>'traceparent', metadata->>'op_ref'
			FROM app.river_job WHERE id=$1`, res.Job.ID).
			Scan(&gotSeq, &gotNestedCount, &gotNestedU64, &gotNestedTag, &gotTP, &gotOpRef))
		if gotSeq != "9007199254740993" || gotNestedCount != "9007199254740993" ||
			gotNestedU64 != "18446744073709551615" || gotNestedTag != "preserve" ||
			gotTP != existingTP || gotOpRef != opRef {
			t.Fatalf("persisted metadata mismatch: seq=%q count=%q u64=%q tag=%q traceparent=%q op_ref=%q",
				gotSeq, gotNestedCount, gotNestedU64, gotNestedTag, gotTP, gotOpRef)
		}
	})
}
