//go:build integration

package integration_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/examples/invitations/jobs/producer"
	platform "example.com/backend/internal/platform/jobs"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/safelog/safelogtest"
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

type dropCommitConn struct {
	net.Conn
	arm     *atomic.Bool
	dropped *atomic.Bool
}

func (c *dropCommitConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if err == nil && n > 0 && c.arm.CompareAndSwap(true, false) {
		c.dropped.Store(true)
		_ = c.Close()
		return 0, io.ErrUnexpectedEOF
	}
	return n, err
}

type captureMailWorker struct {
	*mailworker.Worker
	errCh chan error
}

func (c captureMailWorker) Work(ctx context.Context, job *river.Job[mailenqueue.Args]) error {
	err := c.Worker.Work(ctx, job)
	select {
	case c.errCh <- err:
	default:
	}
	return err
}

func TestInvitationRequiresNewMail(t *testing.T) {
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../jobs")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	admin := connectConn(t, cluster.AdminDSN("invitations"))
	app := openPool(t, "invitations", cluster.Config("invitations_app"))

	provider, trust, profile := invitationIssuer(t)
	team, account := uuid.New().String(), uuid.New().String()
	_, err := admin.Exec(ctx, "INSERT INTO app.invitation_accounts VALUES ($1,'admin',$2)", provider.Issuer, account)
	check(t, err)
	_, err = admin.Exec(ctx, `INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
		VALUES ($1,$2,true,true,true)`, team, account)
	check(t, err)
	enqueue, err := producer.New()
	check(t, err)
	inv := svc.Invitations{DB: app, AfterCreate: enqueue, DeliveryAccessSQL: producer.AccessSQL}
	check(t, inv.CheckStartup(ctx))
	service, err := newServiceContext(4096, trust, profile, team, inv)
	check(t, err)
	api := mountInvitations(t, service, inv.Ready, new(atomic.Int32))
	token := provider.Access(t, "admin", "session", profile.Audience)
	invite := func(key, body string) *http.Request {
		t.Helper()
		req := post(t, api, body)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Idempotency-Key", `"`+key+`"`)
		return req
	}
	checkState := func(want int) {
		t.Helper()
		expect(t, admin, `SELECT (SELECT count(*) FROM app.invitations) = $1
			AND (SELECT count(*) FROM app.request_receipt) = $1
			AND (SELECT count(*) FROM app.mail_deliveries) = $1
			AND (SELECT count(*) FROM app.river_job) = $1
			AND count(DISTINCT i.id) = $1
			FROM app.invitations i
			JOIN app.request_receipt r ON r.response->>'id' = i.id::text
			JOIN app.mail_deliveries d ON d.source_id = i.id
			JOIN app.river_job j ON j.args->>'delivery_id' = d.delivery_id::text`, want)
	}

	create(t, api, invite(uuid.New().String(), payload))
	_, err = admin.Exec(ctx, "CREATE UNIQUE INDEX one_notice_per_kind ON app.mail_deliveries (source_kind)")
	check(t, err)
	defer func() {
		cleanCtx, cleanCancel := cleanupCtx(t)
		defer cleanCancel()
		_, _ = admin.Exec(cleanCtx, "DROP INDEX IF EXISTS app.one_notice_per_kind")
	}()
	next := uuid.New().String()
	send(t, api, invite(next, changed), http.StatusInternalServerError, "internal")
	checkState(1)
	_, err = admin.Exec(ctx, "DROP INDEX app.one_notice_per_kind")
	check(t, err)
	id := create(t, api, invite(next, changed))
	if replay := create(t, api, invite(next, changed)); replay != id {
		t.Fatalf("replay after rollback returned %q, want %q", replay, id)
	}
	checkState(2)
}

type dispatchSuite struct {
	cluster    *pgtest.Cluster
	admin      *pgx.Conn
	lockConn   *pgx.Conn
	app        *pgxpool.Pool
	pool       *pgxpool.Pool
	enqueue    func(context.Context, pgx.Tx, string) error
	mailSrv    *mailtest.Server
	client     *resend.Client
	mailWorker resendworker.Local
	logs       *safelogtest.Buffer
}

func newDispatchSuite(t *testing.T) *dispatchSuite {
	t.Helper()
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../jobs")

	admin := connectConn(t, cluster.AdminDSN("invitations"))
	lockConn := connectConn(t, cluster.AdminDSN("invitations"))
	app := openPool(t, "invitations", cluster.Config("invitations_app"))
	pool := openWorkerPool(t, "invitations", cluster.Config("invitations_worker"))
	enqueue, err := producer.New()
	check(t, err)

	mailSrv := mailtest.Start(t)
	client := newResendClient(t, mailSrv.Config("Invitations <no-reply@example.test>"))
	logs := safelogtest.Capture(t)

	s := &dispatchSuite{
		cluster:  cluster,
		admin:    admin,
		lockConn: lockConn,
		app:      app,
		pool:     pool,
		enqueue:  enqueue,
		mailSrv:  mailSrv,
		client:   client,
		mailWorker: resendworker.Local{
			CheckAccess: prepare.CheckSourceAccess,
			PrepareTx:   prepare.Prepare,
		},
		logs: logs,
	}

	s.exec(t, `CREATE TABLE public.test_retry_hold (
		delivery_id text PRIMARY KEY,
		hold_after_attempt integer NOT NULL CHECK (hold_after_attempt >= 1)
	)`)
	s.exec(t, `CREATE FUNCTION public.hold_test_retry() RETURNS trigger
		LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
		BEGIN
			IF OLD.state = 'running'
				AND NEW.state IN ('available', 'retryable')
				AND NEW.attempt >= 1
				AND EXISTS (
					SELECT 1 FROM public.test_retry_hold h
					WHERE h.delivery_id = NEW.args->>'delivery_id'
						AND NEW.attempt <= h.hold_after_attempt
				)
			THEN
				NEW.scheduled_at := GREATEST(NEW.scheduled_at, clock_timestamp() + interval '1 hour');
			END IF;
			RETURN NEW;
		END;
		$$`)
	s.exec(t, `CREATE TRIGGER test_hold_retry
		BEFORE UPDATE ON app.river_job
		FOR EACH ROW EXECUTE FUNCTION public.hold_test_retry()`)
	return s
}

func (s *dispatchSuite) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	_, err := s.admin.Exec(t.Context(), query, args...)
	check(t, err)
}

func (s *dispatchSuite) execCleanup(t *testing.T, query string, args ...any) {
	t.Helper()
	cleanCtx, cancel := cleanupCtx(t)
	defer cancel()
	_, _ = s.admin.Exec(cleanCtx, query, args...)
}

func (s *dispatchSuite) assertSQL(t *testing.T, query string, args ...any) {
	t.Helper()
	var ok bool
	check(t, s.admin.QueryRow(t.Context(), query, args...).Scan(&ok))
	if !ok {
		t.Fatalf("condition failed: %s", query)
	}
}

func (s *dispatchSuite) createInvitation(t *testing.T, invID, recipient string) string {
	t.Helper()
	return createInvitationWithMail(t, t.Context(), s.app, s.admin, s.enqueue, invID, recipient)
}

func (s *dispatchSuite) createInvitationWithCtx(t *testing.T, enqueueCtx context.Context, invID, recipient string) string {
	t.Helper()
	return createInvitationWithMail(t, enqueueCtx, s.app, s.admin, s.enqueue, invID, recipient)
}

func (s *dispatchSuite) runUntil(t *testing.T, transport mailworker.Transport, cond string, args ...any) {
	t.Helper()
	done, errFn, stopRun := startBackground(t, t.Context(), func(runCtx context.Context) error {
		return s.mailWorker.Run(runCtx, s.pool, transport, 2, 2*time.Second)
	})
	awaitSQLOrDone(t, t.Context(), s.admin, done, errFn, 15*time.Second, 15*time.Millisecond, cond, args...)
	check(t, stopRun())
}

func (s *dispatchSuite) runHooked(t *testing.T, hook *queryHook, cond string, args ...any) {
	t.Helper()
	cfg := s.pool.Config()
	cfg.ConnConfig.Tracer = hook
	hookPool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	check(t, err)
	defer hookPool.Close()

	done, errFn, stopRun := startBackground(t, t.Context(), func(runCtx context.Context) error {
		return s.mailWorker.Run(runCtx, hookPool, s.client, 1, 2*time.Second)
	})
	defer func() { _ = stopRun() }()
	awaitSQLOrDone(t, t.Context(), s.admin, done, errFn, 15*time.Second, 15*time.Millisecond, cond, args...)
	check(t, stopRun())
}

func (s *dispatchSuite) assertProviderCalls(t *testing.T, deliveryID string, want int) {
	t.Helper()
	if got := s.mailSrv.CallsFor(deliveryID); got != want {
		t.Fatalf("delivery %s provider POST count = %d, want %d", deliveryID, got, want)
	}
}

func (s *dispatchSuite) holdRetry(t *testing.T, afterAttempt int, deliveryIDs ...string) {
	t.Helper()
	for _, id := range deliveryIDs {
		s.exec(t, `INSERT INTO public.test_retry_hold (delivery_id, hold_after_attempt)
			VALUES ($1, $2)
			ON CONFLICT (delivery_id) DO UPDATE SET hold_after_attempt = EXCLUDED.hold_after_attempt`,
			id, afterAttempt)
	}
}

func (s *dispatchSuite) releaseRetry(t *testing.T, deliveryIDs ...string) {
	t.Helper()
	for _, id := range deliveryIDs {
		s.exec(t, "DELETE FROM public.test_retry_hold WHERE delivery_id=$1", id)
		s.exec(t, `UPDATE app.river_job
			SET state='available', scheduled_at=now()
			WHERE args->>'delivery_id'=$1 AND state IN ('available','retryable') AND finalized_at IS NULL`, id)
	}
}

func (s *dispatchSuite) releaseNextAttempt(t *testing.T, nextHoldAttempt int, deliveryIDs ...string) {
	t.Helper()
	s.holdRetry(t, nextHoldAttempt, deliveryIDs...)
	for _, id := range deliveryIDs {
		s.exec(t, `UPDATE app.river_job
			SET state='available', scheduled_at=now()
			WHERE args->>'delivery_id'=$1 AND state IN ('available','retryable') AND finalized_at IS NULL`, id)
	}
}

func TestInvitationDispatch(t *testing.T) {
	s := newDispatchSuite(t)
	t.Run("schemaAndAccessGuards", s.testSchemaAndAccessGuards)
	t.Run("coreDispatchOutcomesAndRetries", s.testCoreDispatchOutcomesAndRetries)
	t.Run("fencedAttemptRecovery", s.testFencedAttemptRecovery)
	t.Run("uncertainTransitionsAndRenderFailure", s.testUncertainTransitionsAndRenderFailure)
	t.Run("restartConfigDriftAndKeyRotation", s.testRestartConfigDriftAndKeyRotation)
	t.Run("prepareRacesAndInvalidOutbound", s.testPrepareRacesAndInvalidOutbound)
	t.Run("automaticRetryUnderDefaultScheduling", s.testAutomaticRetryUnderDefaultScheduling)
	t.Run("renderFailedAfterUncertainNeedsReconciliation", s.testRenderFailedAfterUncertainNeedsReconciliation)
	t.Run("lostCommitInTx2ConfirmsAccepted", s.testLostCommitInTx2ConfirmsAccepted)
}

func (s *dispatchSuite) testSchemaAndAccessGuards(t *testing.T) {
	ctx := t.Context()
	jobsVerify, err := os.ReadFile("../jobs/verify.sql")
	check(t, err)
	expect(t, s.admin, string(jobsVerify))
	mutTx, err := s.admin.Begin(ctx)
	check(t, err)
	defer func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		_ = postgres.Rollback(cleanCtx, mutTx)
	}()
	_, err = mutTx.Exec(ctx, "CREATE TABLE app.outbox_publication (job_id bigint)")
	check(t, err)
	var jobsVerifyWithOutbox bool
	check(t, mutTx.QueryRow(ctx, string(jobsVerify)).Scan(&jobsVerifyWithOutbox))
	check(t, mutTx.Rollback(ctx))
	if jobsVerifyWithOutbox {
		t.Fatal("jobs/verify.sql passed while app.outbox_publication existed")
	}

	const rollbackID = "3e5cd30f-cea4-4c33-9bbc-247cd68a0533"
	s.exec(t, "REVOKE INSERT (send_by) ON app.mail_deliveries FROM invitations_app")
	defer s.execCleanup(t, "GRANT INSERT (send_by) ON app.mail_deliveries TO invitations_app")
	tx, err := s.app.Begin(ctx)
	check(t, err)
	defer func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		_ = postgres.Rollback(cleanCtx, tx)
	}()
	_, err = tx.Exec(ctx, `INSERT INTO app.invitations (id, team_id, created_by, email)
		VALUES ($1, gen_random_uuid(), gen_random_uuid(), 'rollback@example.test')`, rollbackID)
	check(t, err)
	if err := s.enqueue(ctx, tx, rollbackID); err == nil {
		t.Fatal("expected enqueue failure without send_by INSERT privilege")
	}
	check(t, tx.Rollback(ctx))
	s.assertSQL(t, "SELECT NOT EXISTS(SELECT FROM app.invitations WHERE id=$1) AND NOT EXISTS(SELECT FROM app.mail_deliveries WHERE source_id=$1) AND NOT EXISTS(TABLE app.river_job)", rollbackID)
	s.exec(t, "GRANT INSERT (send_by) ON app.mail_deliveries TO invitations_app")

	s.exec(t, "REVOKE UPDATE (provider_message_id) ON app.mail_deliveries FROM invitations_worker")
	defer s.execCleanup(t, "GRANT UPDATE (provider_message_id) ON app.mail_deliveries TO invitations_worker")
	if err := s.mailWorker.Run(ctx, s.pool, s.client, 1, time.Second); !errors.Is(err, platform.ErrAccess) {
		t.Fatalf("missing delivery update grant: %v", err)
	}
	s.exec(t, "GRANT UPDATE (provider_message_id) ON app.mail_deliveries TO invitations_worker")

	s.exec(t, "REVOKE SELECT ON app.invitation_mail_source FROM invitations_worker")
	defer s.execCleanup(t, "GRANT SELECT ON app.invitation_mail_source TO invitations_worker")
	if err := s.mailWorker.Run(ctx, s.pool, s.client, 1, time.Second); !errors.Is(err, platform.ErrAccess) {
		t.Fatalf("missing mail source grant: %v", err)
	}
	s.exec(t, "GRANT SELECT ON app.invitation_mail_source TO invitations_worker")
}

func (s *dispatchSuite) testCoreDispatchOutcomesAndRetries(t *testing.T) {
	ctx := t.Context()
	const (
		opRef          = "0123456789abcdef"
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
		zeroWinID      = "2e5cd30f-cea4-4c33-9bbc-247cd68a0532"
	)

	activeDelivery := s.createInvitationWithCtx(t, local.WithOperationRef(ctx, opRef), active, "active@example.test")
	s.assertSQL(t, `SELECT metadata->>'op_ref'=$1 FROM app.river_job WHERE args->>'delivery_id'=$2`, opRef, activeDelivery)
	inserter, err := jobenqueue.NewInserter()
	check(t, err)
	txDup, err := s.app.Begin(ctx)
	check(t, err)
	defer func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		_ = postgres.Rollback(cleanCtx, txDup)
	}()
	_, created, err := mailenqueue.RecordTx(ctx, txDup, inserter, mailenqueue.Spec{
		DeliveryKey:     "invitation:" + active,
		SourceKind:      producer.SourceKind,
		SourceID:        active,
		TemplateName:    producer.TemplateName,
		TemplateVersion: producer.TemplateV1,
		SendBy:          time.Now().UTC().Add(producer.SendWindow),
	})
	check(t, err)
	if created {
		t.Fatal("duplicate delivery key created another invitation email")
	}
	check(t, txDup.Commit(ctx))
	s.assertSQL(t, "SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$1", active)
	s.assertSQL(t, "SELECT count(*)=1 FROM app.river_job WHERE queue='mail' AND kind=$1 AND args->>'delivery_id'=$2", mailenqueue.Kind, activeDelivery)

	revokedDelivery := s.createInvitation(t, revoked, "revoked@example.test")
	expiredDelivery := s.createInvitation(t, expired, "expired@example.test")
	lostInWinDelivery := s.createInvitation(t, lostWithin22h, "lost-in@example.test")
	lostPastDelivery := s.createInvitation(t, lostPast22h, "lost-past@example.test")
	revokedAfterDelivery := s.createInvitation(t, revokedAfter, "revoked-after@example.test")
	rejectedDelivery := s.createInvitation(t, rejected422, "bad-422@example.test")
	retryDelivery := s.createInvitation(t, retry429And401, "retry@example.test")
	conflictDelivery := s.createInvitation(t, conflict409, "conflict@example.test")
	concurrentDelivery := s.createInvitation(t, concurrent409, "concurrent@example.test")
	exhaustedDelivery := s.createInvitation(t, exhaustedID, "exhausted@example.test")

	batchIDs := []string{
		activeDelivery, revokedDelivery, expiredDelivery,
		lostInWinDelivery, lostPastDelivery, revokedAfterDelivery,
		rejectedDelivery, retryDelivery, conflictDelivery,
		concurrentDelivery, exhaustedDelivery,
	}

	s.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", revoked)
	s.exec(t, "UPDATE app.mail_deliveries SET send_by=now() WHERE delivery_id=$1", expiredDelivery)
	s.exec(t, "UPDATE app.river_job SET max_attempts=1 WHERE args->>'delivery_id'=$1", exhaustedDelivery)

	s.mailSrv.QueueFor(lostInWinDelivery, mailtest.Action{DropAfterAccept: true})
	s.mailSrv.QueueFor(lostPastDelivery, mailtest.Action{DropAfterAccept: true})
	s.mailSrv.QueueFor(revokedAfterDelivery, mailtest.Action{DropAfterAccept: true})
	s.mailSrv.QueueFor(rejectedDelivery, mailtest.Action{Status: 422, ErrorName: "validation_error"})
	s.mailSrv.QueueFor(retryDelivery,
		mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"},
		mailtest.Action{Status: 401, ErrorName: "missing_api_key"},
	)
	s.mailSrv.QueueFor(conflictDelivery, mailtest.Action{Status: 409, ErrorName: "invalid_idempotent_request"})
	s.mailSrv.QueueFor(concurrentDelivery, mailtest.Action{Status: 409, ErrorName: "concurrent_idempotent_requests"})
	s.mailSrv.QueueFor(exhaustedDelivery, mailtest.Action{Status: 500, ErrorName: "application_error"})

	s.holdRetry(t, 1, retryDelivery, lostInWinDelivery, lostPastDelivery, revokedAfterDelivery, concurrentDelivery)
	s.runUntil(t, s.client, `SELECT count(*)=11 FROM app.river_job WHERE args->>'delivery_id'=ANY($1) AND attempt >= 1 AND state <> 'running'`, batchIDs)

	s.assertSQL(t, `SELECT d.status='accepted' AND d.provider_name='resend' AND d.provider_message_id IS NOT NULL
		AND d.provider_replayed=false AND d.attempt_count=1 AND d.accepted_at IS NOT NULL AND d.finalized_at IS NOT NULL
		AND j.state='completed' AND j.attempt=1
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, activeDelivery)
	s.assertProviderCalls(t, activeDelivery, 1)
	storedActive, ok := s.mailSrv.ByKey(activeDelivery)
	if !ok || len(storedActive.To) != 1 || storedActive.To[0] != "active@example.test" ||
		storedActive.Headers["X-Entity-Ref-ID"] != activeDelivery ||
		!strings.Contains(storedActive.Text, active) || !strings.Contains(storedActive.HTML, active) {
		t.Fatalf("unexpected active stored email: %+v", storedActive)
	}

	s.assertSQL(t, `SELECT d.status='cancelled' AND d.cancel_reason='revoked' AND d.finalized_at IS NOT NULL
		AND d.uncertain_since IS NULL AND d.attempt_count=0 AND j.state='completed' AND j.attempt=1
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, revokedDelivery)
	s.assertProviderCalls(t, revokedDelivery, 0)
	if _, sent := s.mailSrv.ByKey(revokedDelivery); sent {
		t.Fatal("revoked invitation contacted provider")
	}

	s.assertSQL(t, `SELECT d.status='cancelled' AND d.cancel_reason='expired' AND d.finalized_at IS NOT NULL
		AND d.uncertain_since IS NULL AND d.attempt_count=0 AND j.state='completed' AND j.attempt=1
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, expiredDelivery)
	s.assertProviderCalls(t, expiredDelivery, 0)
	if _, sent := s.mailSrv.ByKey(expiredDelivery); sent {
		t.Fatal("expired invitation contacted provider")
	}

	s.assertSQL(t, `SELECT d.status='failed_permanent' AND d.last_error_code='mail_rejected' AND d.finalized_at IS NOT NULL
		AND d.attempt_count=1 AND j.state='cancelled' AND j.attempt=1 AND cardinality(j.errors)=1
		AND j.errors[1]->>'error'='JobCancelError: mail_rejected'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, rejectedDelivery)
	s.assertProviderCalls(t, rejectedDelivery, 1)

	s.assertSQL(t, `SELECT d.status='needs_reconciliation' AND d.last_error_code='mail_conflict' AND d.attempt_count=1
		AND j.state='cancelled' AND j.attempt=1 AND cardinality(j.errors)=1
		AND j.errors[1]->>'error'='JobCancelError: mail_conflict'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, conflictDelivery)
	s.assertProviderCalls(t, conflictDelivery, 1)

	s.assertSQL(t, `SELECT d.status='retryable' AND d.uncertain_since IS NULL AND d.last_error_code='mail_rate_limited'
		AND d.attempt_count=1 AND j.state IN ('available','retryable') AND j.attempt=1
		AND cardinality(j.errors)=1 AND j.errors[1]->>'error'='mail_rate_limited'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, retryDelivery)
	s.assertProviderCalls(t, retryDelivery, 1)

	for _, uncertainID := range []string{lostInWinDelivery, lostPastDelivery, revokedAfterDelivery} {
		s.assertSQL(t, `SELECT d.status='uncertain' AND d.uncertain_since IS NOT NULL AND d.last_error_code='mail_unconfirmed'
			AND d.provider_message_id IS NULL AND d.attempt_count=1 AND j.state IN ('available','retryable')
			AND j.attempt=1 AND cardinality(j.errors)=1 AND j.errors[1]->>'error'='mail_unconfirmed'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, uncertainID)
		s.assertProviderCalls(t, uncertainID, 1)
	}

	s.assertSQL(t, `SELECT d.status='uncertain' AND d.uncertain_since IS NOT NULL AND d.last_error_code='mail_concurrent'
		AND d.provider_message_id IS NULL AND d.attempt_count=1 AND j.state IN ('available','retryable')
		AND j.attempt=1 AND cardinality(j.errors)=1 AND j.errors[1]->>'error'='mail_concurrent'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, concurrentDelivery)
	s.assertProviderCalls(t, concurrentDelivery, 1)

	s.assertSQL(t, `SELECT d.status='uncertain' AND d.uncertain_since IS NOT NULL AND d.attempt_count=1
		AND j.state='discarded' AND j.attempt=1 AND j.max_attempts=1 AND cardinality(j.errors)=1
		AND j.errors[1]->>'error'='mail_unconfirmed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, exhaustedDelivery)
	s.assertProviderCalls(t, exhaustedDelivery, 1)

	s.exec(t, "UPDATE app.mail_deliveries SET uncertain_since=now()-interval '23 hours' WHERE delivery_id=$1", lostPastDelivery)
	s.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", revokedAfter)
	s.releaseRetry(t, lostInWinDelivery, lostPastDelivery, revokedAfterDelivery, concurrentDelivery)
	s.releaseNextAttempt(t, 2, retryDelivery)

	s.runUntil(t, s.client, `SELECT (SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$1)
		AND (SELECT status='needs_reconciliation' FROM app.mail_deliveries WHERE delivery_id=$2)
		AND (SELECT status='needs_reconciliation' FROM app.mail_deliveries WHERE delivery_id=$3)
		AND (SELECT status='accepted' FROM app.mail_deliveries WHERE delivery_id=$4)
		AND (SELECT status='retryable' AND last_error_code='mail_auth_or_domain' FROM app.mail_deliveries WHERE delivery_id=$5)
		AND NOT EXISTS (SELECT FROM app.river_job WHERE state='running')`,
		lostInWinDelivery, lostPastDelivery, revokedAfterDelivery, concurrentDelivery, retryDelivery)

	s.assertSQL(t, `SELECT d.status='accepted' AND d.provider_replayed=true AND d.attempt_count=2
		AND d.provider_message_id IS NOT NULL AND j.state='completed' AND j.attempt=2
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, lostInWinDelivery)
	s.assertProviderCalls(t, lostInWinDelivery, 2)

	s.assertSQL(t, `SELECT d.status='needs_reconciliation' AND d.last_error_code='mail_reconciliation_required'
		AND d.provider_message_id IS NULL AND d.attempt_count=1
		AND j.state='cancelled' AND j.attempt=2 AND j.errors[2]->>'error'='JobCancelError: mail_reconciliation_required'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, lostPastDelivery)
	s.assertProviderCalls(t, lostPastDelivery, 1)

	s.assertSQL(t, `SELECT d.status='needs_reconciliation' AND d.last_error_code='mail_revoked_after_uncertain'
		AND d.provider_message_id IS NULL AND d.attempt_count=1
		AND j.state='cancelled' AND j.attempt=2 AND j.errors[2]->>'error'='JobCancelError: mail_revoked_after_uncertain'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, revokedAfterDelivery)
	s.assertProviderCalls(t, revokedAfterDelivery, 1)

	s.assertSQL(t, `SELECT d.status='accepted' AND d.attempt_count=2 AND j.state='completed' AND j.attempt=2
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, concurrentDelivery)
	s.assertProviderCalls(t, concurrentDelivery, 2)

	s.assertSQL(t, `SELECT d.status='retryable' AND d.uncertain_since IS NULL AND d.last_error_code='mail_auth_or_domain'
		AND d.attempt_count=2 AND j.state IN ('available','retryable') AND j.attempt=2
		AND cardinality(j.errors)=2 AND j.errors[2]->>'error'='mail_auth_or_domain'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, retryDelivery)
	s.assertProviderCalls(t, retryDelivery, 2)
	s.releaseRetry(t, retryDelivery)
	s.runUntil(t, s.client, `SELECT status='accepted' AND attempt_count=3 FROM app.mail_deliveries WHERE delivery_id=$1`, retryDelivery)
	s.assertProviderCalls(t, retryDelivery, 3)

	zeroDelivery := s.createInvitation(t, zeroWinID, "zerowin@example.test")
	s.mailSrv.QueueFor(zeroDelivery, mailtest.Action{DropAfterAccept: true})
	callsBeforeZero := s.mailSrv.Calls()
	s.runUntil(t, zeroWindowTransport{inner: s.client}, `SELECT status='needs_reconciliation' AND last_error_code='mail_reconciliation_required' FROM app.mail_deliveries WHERE delivery_id=$1`, zeroDelivery)
	if s.mailSrv.Calls() != callsBeforeZero+1 {
		t.Fatalf("zero-window transport made %d calls, want 1", s.mailSrv.Calls()-callsBeforeZero)
	}
	if !strings.Contains(s.logs.String(), `"op_ref":"`+opRef+`"`) || !strings.Contains(s.logs.String(), `"job_id":`) {
		t.Fatalf("missing correlated op_ref or job_id in river attempt logs: %s", s.logs.String())
	}

	s.exec(t, "UPDATE app.invitations SET access_revoked=false WHERE id=$1", revoked)
	s.exec(t, "UPDATE app.river_job SET finalized_at=now()-interval '30 days' WHERE state IN ('discarded','cancelled')")
	var replayJobID int64
	check(t, s.admin.QueryRow(ctx, `INSERT INTO app.river_job (kind,queue,args,max_attempts)
		VALUES ($1,'mail',jsonb_build_object('delivery_id',$2::text),1) RETURNING id`, mailenqueue.Kind, revokedDelivery).Scan(&replayJobID))
	run, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	cfg := s.pool.Config()
	cfg.ConnConfig.Tracer = &stopAfterCompletion{stop}
	interrupted, err := pgxpool.NewWithConfig(run, cfg)
	check(t, err)
	defer interrupted.Close()
	check(t, s.mailWorker.Run(run, interrupted, s.client, 1, time.Second))
	s.assertSQL(t, `SELECT state='available' AND attempt=0 AND cardinality(attempted_by)=1
		AND coalesce(cardinality(errors),0)=0 FROM app.river_job WHERE id=$1`, replayJobID)
	s.runUntil(t, s.client, `SELECT state='completed' FROM app.river_job WHERE id=$1`, replayJobID)
	s.assertSQL(t, `SELECT status='cancelled' AND cancel_reason='revoked' FROM app.mail_deliveries WHERE delivery_id=$1`, revokedDelivery)
	s.assertSQL(t, `SELECT state='discarded' FROM app.river_job WHERE args->>'delivery_id'=$1`, exhaustedDelivery)
	s.assertSQL(t, `SELECT NOT EXISTS (
		SELECT FROM app.river_job, unnest(errors) AS e
		WHERE e::text LIKE '%@example.test%' OR e::text LIKE '%`+s.mailSrv.APIKey+`%'
	)`)
}

func (s *dispatchSuite) testFencedAttemptRecovery(t *testing.T) {
	ctx := t.Context()
	const fencedID = "4e5cd30f-cea4-4c33-9bbc-247cd68a0534"
	fencedDelivery := s.createInvitation(t, fencedID, "fenced@example.test")
	s.holdRetry(t, 1, fencedDelivery)
	started := make(chan struct{})
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	s.mailSrv.QueueFor(fencedDelivery, mailtest.Action{Started: started, Block: release})

	fenceDone, fenceErrFn, stopFence := startBackground(t, ctx, func(runFence context.Context) error {
		return s.mailWorker.Run(runFence, s.pool, s.client, 2, 2*time.Second)
	})
	defer releaseOnce()

	waitCtx, waitCancel := context.WithTimeout(ctx, 15*time.Second)
	select {
	case <-started:
	case <-fenceDone:
		waitCancel()
		t.Fatalf("worker exited before reaching provider: %v", fenceErrFn())
	case <-waitCtx.Done():
		waitCancel()
		t.Fatal("timed out waiting for fenced attempt to reach provider")
	}
	waitCancel()

	newAttempt := uuid.New().String()
	s.exec(t, `UPDATE app.mail_deliveries SET active_attempt_id=$2 WHERE delivery_id=$1`, fencedDelivery, newAttempt)
	releaseOnce()
	awaitSQLOrDone(t, ctx, s.admin, fenceDone, fenceErrFn, 15*time.Second, 15*time.Millisecond,
		`SELECT state IN ('available','retryable') AND attempt=1 AND cardinality(errors)=1 AND errors[1]->>'error'='mail_unconfirmed'
		FROM app.river_job WHERE args->>'delivery_id'=$1`, fencedDelivery)
	check(t, stopFence())

	s.assertSQL(t, `SELECT status='dispatching' AND active_attempt_id=$2 AND provider_message_id IS NULL AND attempt_count=1
		FROM app.mail_deliveries WHERE delivery_id=$1`, fencedDelivery, newAttempt)
	s.assertProviderCalls(t, fencedDelivery, 1)
	s.releaseRetry(t, fencedDelivery)
	s.runUntil(t, s.client, `SELECT status='accepted' AND provider_replayed=true AND attempt_count=2
		FROM app.mail_deliveries WHERE delivery_id=$1`, fencedDelivery)
	s.assertProviderCalls(t, fencedDelivery, 2)
}

func (s *dispatchSuite) testUncertainTransitionsAndRenderFailure(t *testing.T) {
	const (
		uncertainThen422 = "5e5cd30f-cea4-4c33-9bbc-247cd68a0535"
		invalid200ID     = "6e5cd30f-cea4-4c33-9bbc-247cd68a0536"
		renderFailID     = "7e5cd30f-cea4-4c33-9bbc-247cd68a0537"
		expiredAfterID   = "8e5cd30f-cea4-4c33-9bbc-247cd68a0538"
	)
	u422Delivery := s.createInvitation(t, uncertainThen422, "u422@example.test")
	inv200Delivery := s.createInvitation(t, invalid200ID, "inv200@example.test")
	renderDelivery := s.createInvitation(t, renderFailID, "render@example.test")
	expAfterDelivery := s.createInvitation(t, expiredAfterID, "exp-after@example.test")

	s.exec(t, "UPDATE app.mail_deliveries SET template_version=99 WHERE delivery_id=$1", renderDelivery)
	s.mailSrv.QueueFor(u422Delivery,
		mailtest.Action{DropAfterAccept: true},
		mailtest.Action{Status: 422, ErrorName: "validation_error"},
	)
	s.mailSrv.QueueFor(inv200Delivery, mailtest.Action{InvalidJSON200: true})
	s.mailSrv.QueueFor(expAfterDelivery, mailtest.Action{DropAfterAccept: true})

	s.holdRetry(t, 1, u422Delivery, inv200Delivery, expAfterDelivery)
	s.runUntil(t, s.client, `SELECT (SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$1)
		AND (SELECT status='uncertain' AND last_error_code='mail_invalid_reply' FROM app.mail_deliveries WHERE delivery_id=$2)
		AND (SELECT status='failed_permanent' AND last_error_code='mail_render_failed' FROM app.mail_deliveries WHERE delivery_id=$3)
		AND (SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$4)
		AND NOT EXISTS (SELECT FROM app.river_job WHERE state='running')`,
		u422Delivery, inv200Delivery, renderDelivery, expAfterDelivery)

	s.assertSQL(t, `SELECT d.status='uncertain' AND d.uncertain_since IS NOT NULL AND d.last_error_code='mail_unconfirmed'
		AND d.attempt_count=1 AND j.state IN ('available','retryable') AND j.attempt=1
		AND cardinality(j.errors)=1 AND j.errors[1]->>'error'='mail_unconfirmed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, u422Delivery)
	s.assertProviderCalls(t, u422Delivery, 1)
	s.assertSQL(t, `SELECT d.status='uncertain' AND d.uncertain_since IS NOT NULL AND d.last_error_code='mail_invalid_reply'
		AND d.attempt_count=1 AND j.state IN ('available','retryable') AND j.attempt=1
		AND cardinality(j.errors)=1 AND j.errors[1]->>'error'='mail_invalid_reply'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, inv200Delivery)
	s.assertProviderCalls(t, inv200Delivery, 1)
	s.assertSQL(t, `SELECT d.status='uncertain' AND d.uncertain_since IS NOT NULL AND d.last_error_code='mail_unconfirmed'
		AND d.attempt_count=1 AND j.state IN ('available','retryable') AND j.attempt=1
		AND cardinality(j.errors)=1 AND j.errors[1]->>'error'='mail_unconfirmed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, expAfterDelivery)
	s.assertProviderCalls(t, expAfterDelivery, 1)
	s.assertProviderCalls(t, renderDelivery, 0)

	s.exec(t, "UPDATE app.mail_deliveries SET send_by=now() WHERE delivery_id=$1", expAfterDelivery)
	s.releaseRetry(t, u422Delivery, inv200Delivery, expAfterDelivery)

	s.runUntil(t, s.client, `SELECT (SELECT status='needs_reconciliation' AND last_error_code='mail_reconciliation_required' FROM app.mail_deliveries WHERE delivery_id=$1)
		AND (SELECT status='accepted' AND provider_replayed=true AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$2)
		AND (SELECT status='needs_reconciliation' AND last_error_code='mail_reconciliation_required' FROM app.mail_deliveries WHERE delivery_id=$3)
		AND NOT EXISTS (SELECT FROM app.river_job WHERE state='running')`,
		u422Delivery, inv200Delivery, expAfterDelivery)

	s.assertSQL(t, `SELECT state='cancelled' AND attempt=2 AND errors[2]->>'error'='JobCancelError: mail_reconciliation_required'
		FROM app.river_job WHERE args->>'delivery_id'=$1`, u422Delivery)
	s.assertProviderCalls(t, u422Delivery, 2)
	s.assertProviderCalls(t, inv200Delivery, 2)
	s.assertSQL(t, `SELECT state='cancelled' AND attempt=1 AND errors[1]->>'error'='JobCancelError: mail_render_failed'
		FROM app.river_job WHERE args->>'delivery_id'=$1`, renderDelivery)
	s.assertSQL(t, `SELECT state='cancelled' AND attempt=2 AND errors[2]->>'error'='JobCancelError: mail_reconciliation_required'
		FROM app.river_job WHERE args->>'delivery_id'=$1`, expAfterDelivery)
	s.assertProviderCalls(t, expAfterDelivery, 1)
}

func (s *dispatchSuite) testRestartConfigDriftAndKeyRotation(t *testing.T) {
	const (
		restartFromID    = "9e5cd30f-cea4-4c33-9bbc-247cd68a0539"
		restartAccountID = "de5cd30f-cea4-4c33-9bbc-247cd68a0543"
		restartRotatedID = "ee5cd30f-cea4-4c33-9bbc-247cd68a0544"
	)
	restartFromDel := s.createInvitation(t, restartFromID, "restart-from@example.test")
	restartAccountDel := s.createInvitation(t, restartAccountID, "restart-account@example.test")
	s.mailSrv.QueueFor(restartFromDel, mailtest.Action{DropAfterAccept: true})
	s.mailSrv.QueueFor(restartAccountDel, mailtest.Action{DropAfterAccept: true})
	s.holdRetry(t, 1, restartFromDel, restartAccountDel)
	s.runUntil(t, s.client, `SELECT (SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$1)
		AND (SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$2)
		AND NOT EXISTS (SELECT FROM app.river_job WHERE state='running')`,
		restartFromDel, restartAccountDel)

	for _, restartID := range []string{restartFromDel, restartAccountDel} {
		s.assertSQL(t, `SELECT d.status='uncertain' AND d.uncertain_since IS NOT NULL AND d.last_error_code='mail_unconfirmed'
			AND d.attempt_count=1 AND j.state IN ('available','retryable') AND j.attempt=1
			AND cardinality(j.errors)=1 AND j.errors[1]->>'error'='mail_unconfirmed'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, restartID)
		s.assertProviderCalls(t, restartID, 1)
	}

	changedFromClient := newResendClient(t, s.mailSrv.Config("Changed <other@example.test>"))
	callsBeforeFrom := s.mailSrv.Calls()
	s.releaseRetry(t, restartFromDel)
	s.runUntil(t, changedFromClient, `SELECT state IN ('cancelled','completed') FROM app.river_job WHERE args->>'delivery_id'=$1`, restartFromDel)
	if s.mailSrv.Calls() != callsBeforeFrom {
		t.Fatalf("changed From made %d unexpected HTTP calls", s.mailSrv.Calls()-callsBeforeFrom)
	}
	s.assertSQL(t, `SELECT status='needs_reconciliation' AND last_error_code='mail_conflict' FROM app.mail_deliveries WHERE delivery_id=$1`, restartFromDel)

	otherAcctCfg := s.mailSrv.Config("Invitations <no-reply@example.test>")
	otherAcctCfg.AccountID = "different-account"
	otherAcctClient := newResendClient(t, otherAcctCfg)
	callsBeforeAcct := s.mailSrv.Calls()
	s.releaseRetry(t, restartAccountDel)
	s.runUntil(t, otherAcctClient, `SELECT state IN ('cancelled','completed') FROM app.river_job WHERE args->>'delivery_id'=$1`, restartAccountDel)
	if s.mailSrv.Calls() != callsBeforeAcct {
		t.Fatalf("changed AccountID made %d unexpected HTTP calls", s.mailSrv.Calls()-callsBeforeAcct)
	}
	s.assertSQL(t, `SELECT status='needs_reconciliation' AND last_error_code='mail_reconciliation_required' FROM app.mail_deliveries WHERE delivery_id=$1`, restartAccountDel)

	rotSrv := mailtest.Start(t)
	rotInitialClient := newResendClient(t, rotSrv.Config("Invitations <no-reply@example.test>"))
	restartRotatedDel := s.createInvitation(t, restartRotatedID, "restart-rotated@example.test")
	rotSrv.QueueFor(restartRotatedDel, mailtest.Action{DropAfterAccept: true})
	s.holdRetry(t, 1, restartRotatedDel)
	s.runUntil(t, rotInitialClient, `SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$1`, restartRotatedDel)
	if got := rotSrv.CallsFor(restartRotatedDel); got != 1 {
		t.Fatalf("rotation initial calls = %d, want 1", got)
	}
	storedRotatedBefore, ok := rotSrv.ByKey(restartRotatedDel)
	if !ok {
		t.Fatal("expected provider to have accepted restartRotatedDel before drop")
	}
	rotatedKey := rotSrv.RotateAPIKey(t)
	rotAfterClient := newResendClient(t, rotSrv.Config("Invitations <no-reply@example.test>"))
	s.releaseRetry(t, restartRotatedDel)
	s.runUntil(t, rotAfterClient, `SELECT status='accepted' AND provider_replayed=true AND attempt_count=2
		AND provider_message_id=$2 FROM app.mail_deliveries WHERE delivery_id=$1`,
		restartRotatedDel, storedRotatedBefore.ID)
	if got := rotSrv.CallsFor(restartRotatedDel); got != 2 {
		t.Fatalf("rotation post-replay calls = %d, want 2", got)
	}
	s.assertSQL(t, `SELECT NOT EXISTS (
		SELECT FROM app.river_job, unnest(errors) AS e
		WHERE e::text LIKE '%`+rotatedKey+`%'
	)`)
}

func (s *dispatchSuite) testPrepareRacesAndInvalidOutbound(t *testing.T) {
	ctx := t.Context()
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
	checkHookErr := func(tb *testing.T) {
		tb.Helper()
		hookErrMu.Lock()
		err := hookErr
		hookErr = nil
		hookErrMu.Unlock()
		check(tb, err)
	}
	waitUntilClock := func(query string, arg any) {
		pending := errors.New("clock not reached")
		_, err := backoff.Retry(ctx, func() (struct{}, error) {
			var passed bool
			if err := s.lockConn.QueryRow(ctx, query, arg).Scan(&passed); err != nil {
				return struct{}{}, backoff.Permanent(err)
			}
			if !passed {
				return struct{}{}, pending
			}
			return struct{}{}, nil
		}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
		recordHookErr(err)
	}

	testInvitation := uuid.New().String()
	testDelivery := s.createInvitation(t, testInvitation, "race@example.test")
	s.runHooked(t, &queryHook{startMatch: "request_sha256, first_attempted_at", onStart: func() {
		_, err := s.lockConn.Exec(ctx, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", testInvitation)
		recordHookErr(err)
	}}, `SELECT state IN ('completed','cancelled') FROM app.river_job WHERE args->>'delivery_id'=$1`, testDelivery)
	checkHookErr(t)
	s.assertSQL(t, "SELECT access_revoked FROM app.invitations WHERE id=$1", testInvitation)
	if _, sent := s.mailSrv.ByKey(testDelivery); sent {
		t.Fatal("provider accepted invitation revoked before delivery row lock")
	}

	const (
		lockExpirePreID = "ce5cd30f-cea4-4c33-9bbc-247cd68a0542"
		lockWindowUncID = "0e5cd30f-cea4-4c33-9bbc-247cd68a0546"
		unc429ID        = "2f5cd30f-cea4-4c33-9bbc-247cd68a0548"
		nilSendID       = "3f5cd30f-cea4-4c33-9bbc-247cd68a0549"
		zeroHashID      = "4f5cd30f-cea4-4c33-9bbc-247cd68a0550"
	)

	lockExpirePreDel := s.createInvitation(t, lockExpirePreID, "lock-expire-pre@example.test")
	callsBeforeLockExp := s.mailSrv.Calls()
	var preReached atomic.Bool
	s.runHooked(t, &queryHook{
		startMatch: "request_sha256, first_attempted_at",
		endMatch:   "request_sha256, first_attempted_at",
		onStart: func() {
			_, err := s.lockConn.Exec(ctx, "UPDATE app.mail_deliveries SET send_by=clock_timestamp()+interval '400 milliseconds' WHERE delivery_id=$1", lockExpirePreDel)
			recordHookErr(err)
		},
		onEnd: func() {
			preReached.Store(true)
			waitUntilClock("SELECT clock_timestamp() >= send_by + interval '20 milliseconds' FROM app.mail_deliveries WHERE delivery_id=$1", lockExpirePreDel)
		},
	}, `SELECT state IN ('completed','cancelled') FROM app.river_job WHERE args->>'delivery_id'=$1`, lockExpirePreDel)
	checkHookErr(t)
	if !preReached.Load() {
		t.Fatal("pre-send expiry test did not reach Prepare before send_by")
	}
	if s.mailSrv.Calls() != callsBeforeLockExp {
		t.Fatalf("expired delivery during Prepare made %d HTTP calls, want 0", s.mailSrv.Calls()-callsBeforeLockExp)
	}
	s.assertSQL(t, `SELECT d.status='cancelled' AND d.cancel_reason='expired' AND d.attempt_count=0
		AND j.state='completed' AND j.attempt=1
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, lockExpirePreDel)

	lockWindowUncDel := s.createInvitation(t, lockWindowUncID, "lock-window-unc@example.test")
	s.holdRetry(t, 1, lockWindowUncDel)
	s.mailSrv.QueueFor(lockWindowUncDel, mailtest.Action{DropAfterAccept: true})
	s.runUntil(t, s.client, `SELECT status='uncertain' FROM app.mail_deliveries WHERE delivery_id=$1`, lockWindowUncDel)
	s.assertSQL(t, `SELECT d.status='uncertain' AND d.uncertain_since IS NOT NULL AND d.attempt_count=1
		AND j.state IN ('available','retryable') AND j.attempt=1 AND cardinality(j.errors)=1
		AND j.errors[1]->>'error'='mail_unconfirmed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, lockWindowUncDel)
	s.assertProviderCalls(t, lockWindowUncDel, 1)

	s.releaseRetry(t, lockWindowUncDel)
	callsBeforeWinExp := s.mailSrv.Calls()
	var winReached atomic.Bool
	s.runHooked(t, &queryHook{
		startMatch: "request_sha256, first_attempted_at",
		endMatch:   "request_sha256, first_attempted_at",
		onStart: func() {
			_, err := s.lockConn.Exec(ctx, "UPDATE app.mail_deliveries SET uncertain_since=clock_timestamp()-interval '22 hours'+interval '400 milliseconds' WHERE delivery_id=$1", lockWindowUncDel)
			recordHookErr(err)
		},
		onEnd: func() {
			winReached.Store(true)
			waitUntilClock("SELECT clock_timestamp() >= uncertain_since + interval '22 hours 20 milliseconds' FROM app.mail_deliveries WHERE delivery_id=$1", lockWindowUncDel)
		},
	}, `SELECT state IN ('completed','cancelled') FROM app.river_job WHERE args->>'delivery_id'=$1`, lockWindowUncDel)
	checkHookErr(t)
	if !winReached.Load() {
		t.Fatal("uncertain idempotency window expiry test did not reach Prepare before window")
	}
	if s.mailSrv.Calls() != callsBeforeWinExp {
		t.Fatalf("uncertain delivery crossing idempotency window during Prepare made %d HTTP calls, want 0", s.mailSrv.Calls()-callsBeforeWinExp)
	}
	s.assertSQL(t, `SELECT d.status='needs_reconciliation' AND d.last_error_code='mail_reconciliation_required'
		AND d.attempt_count=1 AND j.state='cancelled' AND j.attempt=2
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, lockWindowUncDel)

	unc429Del := s.createInvitation(t, unc429ID, "unc-429@example.test")
	s.holdRetry(t, 1, unc429Del)
	s.mailSrv.QueueFor(unc429Del,
		mailtest.Action{DropAfterAccept: true},
		mailtest.Action{Status: 429, ErrorName: "rate_limit_exceeded"},
	)
	s.runUntil(t, s.client, `SELECT status='uncertain' AND uncertain_since IS NOT NULL FROM app.mail_deliveries WHERE delivery_id=$1`, unc429Del)
	s.assertSQL(t, `SELECT d.status='uncertain' AND d.uncertain_since IS NOT NULL AND d.last_error_code='mail_unconfirmed'
		AND d.attempt_count=1 AND j.state IN ('available','retryable') AND j.attempt=1
		AND cardinality(j.errors)=1 AND j.errors[1]->>'error'='mail_unconfirmed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, unc429Del)
	s.assertProviderCalls(t, unc429Del, 1)
	s.releaseNextAttempt(t, 2, unc429Del)
	s.runUntil(t, s.client, `SELECT status='uncertain' AND uncertain_since IS NOT NULL AND last_error_code='mail_rate_limited'
		AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$1`, unc429Del)
	s.assertSQL(t, `SELECT d.status='uncertain' AND d.uncertain_since IS NOT NULL AND d.last_error_code='mail_rate_limited'
		AND d.attempt_count=2 AND j.state IN ('available','retryable') AND j.attempt=2
		AND cardinality(j.errors)=2 AND j.errors[2]->>'error'='mail_rate_limited'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, unc429Del)
	s.assertProviderCalls(t, unc429Del, 2)
	s.releaseRetry(t, unc429Del)
	s.runUntil(t, s.client, `SELECT status='accepted' AND provider_replayed=true AND attempt_count=3
		FROM app.mail_deliveries WHERE delivery_id=$1`, unc429Del)
	s.assertProviderCalls(t, unc429Del, 3)

	nilSendDel := s.createInvitation(t, nilSendID, "nil-send@example.test")
	s.runUntil(t, brokenOutboundTransport{out: mailworker.Outbound{RequestSHA256: sha256.Sum256([]byte("x"))}},
		`SELECT status='failed_permanent' AND last_error_code='mail_render_failed' AND attempt_count=0
			FROM app.mail_deliveries WHERE delivery_id=$1`, nilSendDel)

	zeroHashDel := s.createInvitation(t, zeroHashID, "zero-hash@example.test")
	s.runUntil(t, brokenOutboundTransport{out: mailworker.Outbound{Send: func(context.Context) (mailworker.SendResult, error) {
		return mailworker.SendResult{}, errors.New("must not send")
	}}}, `SELECT status='failed_permanent' AND last_error_code='mail_render_failed' AND attempt_count=0
		FROM app.mail_deliveries WHERE delivery_id=$1`, zeroHashDel)
}

func (s *dispatchSuite) testAutomaticRetryUnderDefaultScheduling(t *testing.T) {
	const autoID = "7f5cd30f-cea4-4c33-9bbc-247cd68a0553"
	autoDel := s.createInvitation(t, autoID, "auto-retry@example.test")
	s.mailSrv.QueueFor(autoDel, mailtest.Action{DropAfterAccept: true})

	s.runUntil(t, s.client, `SELECT d.status='accepted' AND d.provider_replayed=true AND d.attempt_count=2
		AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, autoDel)

	storedAuto, ok := s.mailSrv.ByKey(autoDel)
	if !ok {
		t.Fatal("automatic retry delivery missing stored provider email")
	}
	s.assertSQL(t, `SELECT d.status='accepted' AND d.provider_replayed=true
		AND d.attempt_count=2 AND d.uncertain_since IS NOT NULL AND d.provider_message_id=$2
		AND j.state='completed' AND j.attempt=2 AND cardinality(j.errors)=1
		AND j.errors[1]->>'error'='mail_unconfirmed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, autoDel, storedAuto.ID)
	s.assertProviderCalls(t, autoDel, 2)
}

func (s *dispatchSuite) testRenderFailedAfterUncertainNeedsReconciliation(t *testing.T) {
	const uncRenderID = "8f5cd30f-cea4-4c33-9bbc-247cd68a0554"
	uncRenderDel := s.createInvitation(t, uncRenderID, "unc-render@example.test")
	s.holdRetry(t, 1, uncRenderDel)
	s.mailSrv.QueueFor(uncRenderDel, mailtest.Action{DropAfterAccept: true})
	s.runUntil(t, s.client, `SELECT status='uncertain' AND uncertain_since IS NOT NULL FROM app.mail_deliveries WHERE delivery_id=$1`, uncRenderDel)
	s.assertProviderCalls(t, uncRenderDel, 1)

	s.exec(t, "UPDATE app.mail_deliveries SET template_version=99 WHERE delivery_id=$1", uncRenderDel)
	s.releaseRetry(t, uncRenderDel)
	s.runUntil(t, s.client, `SELECT state='cancelled' AND attempt=2 FROM app.river_job WHERE args->>'delivery_id'=$1`, uncRenderDel)

	s.assertSQL(t, `SELECT d.status='needs_reconciliation' AND d.last_error_code='mail_render_failed'
		AND d.uncertain_since IS NOT NULL AND d.finalized_at IS NOT NULL AND d.attempt_count=1
		AND j.state='cancelled' AND j.attempt=2 AND j.errors[2]->>'error'='JobCancelError: mail_render_failed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, uncRenderDel)
	s.assertProviderCalls(t, uncRenderDel, 1)
}

func (s *dispatchSuite) testLostCommitInTx2ConfirmsAccepted(t *testing.T) {
	ctx := t.Context()
	const lostTx2ID = "9f5cd30f-cea4-4c33-9bbc-247cd68a0555"
	lostTx2Del := s.createInvitation(t, lostTx2ID, "lost-tx2@example.test")
	var jobID int64
	check(t, s.admin.QueryRow(ctx, `SELECT id FROM app.river_job WHERE args->>'delivery_id'=$1`, lostTx2Del).Scan(&jobID))

	var arm, dropped atomic.Bool
	dropCfg := s.pool.Config().Copy()
	baseDial := dropCfg.ConnConfig.DialFunc
	if baseDial == nil {
		baseDial = (&net.Dialer{Timeout: 5 * time.Second}).DialContext
	}
	dropCfg.ConnConfig.DialFunc = func(dialCtx context.Context, network, addr string) (net.Conn, error) {
		conn, err := baseDial(dialCtx, network, addr)
		if err != nil {
			return nil, err
		}
		return &dropCommitConn{Conn: conn, arm: &arm, dropped: &dropped}, nil
	}
	dropPool, err := pgxpool.NewWithConfig(ctx, dropCfg)
	check(t, err)
	t.Cleanup(dropPool.Close)

	s.exec(t, `CREATE FUNCTION app.pause_tx2_accept() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		IF NEW.delivery_id = '`+lostTx2Del+`'::uuid AND NEW.status = 'accepted' THEN
			PERFORM pg_advisory_xact_lock(781);
		END IF;
		RETURN NEW;
	END;
	$$;
	CREATE CONSTRAINT TRIGGER pause_tx2_accept AFTER UPDATE ON app.mail_deliveries
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.pause_tx2_accept();`)
	t.Cleanup(func() {
		s.execCleanup(t, "DROP TRIGGER IF EXISTS pause_tx2_accept ON app.mail_deliveries; DROP FUNCTION IF EXISTS app.pause_tx2_accept()")
	})

	_, err = s.lockConn.Exec(ctx, "SELECT pg_advisory_lock(781)")
	check(t, err)
	unlock := sync.OnceFunc(func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		_, _ = s.lockConn.Exec(cleanCtx, "SELECT pg_advisory_unlock(781)")
	})

	workErrCh := make(chan error, 1)
	reg := platform.NewRegistry()
	reg.SetStopBudget(mailworker.DefaultSoftStop, mailworker.DefaultDrain)
	platform.Register(reg, mailenqueue.Queue, 1, captureMailWorker{
		Worker: &mailworker.Worker{
			Pool:        dropPool,
			Transport:   s.client,
			PrepareTx:   prepare.Prepare,
			SendTimeout: 2 * time.Second,
		},
		errCh: workErrCh,
	})
	runDone, runErrFn, stopRun := startBackground(t, ctx, func(runCtx context.Context) error {
		return platform.Run(runCtx, s.pool, reg)
	})
	defer unlock()

	awaitSQLOrDone(t, ctx, s.admin, runDone, runErrFn, 5*time.Second, 5*time.Millisecond, `SELECT EXISTS (
		SELECT FROM pg_locks WHERE locktype='advisory' AND NOT granted AND objsubid=1 AND objid=781::oid
	)`)
	arm.Store(true)
	unlock()

	waitCtx, waitCancel := context.WithTimeout(ctx, 10*time.Second)
	var workErr error
	select {
	case workErr = <-workErrCh:
	case <-runDone:
		waitCancel()
		t.Fatalf("worker exited before reporting work result: %v", runErrFn())
	case <-waitCtx.Done():
		waitCancel()
		t.Fatal("timed out waiting for Work after lost Tx 2 COMMIT")
	}
	waitCancel()
	check(t, stopRun())

	if workErr != nil {
		t.Fatalf("Work after lost Tx 2 COMMIT returned %v, want nil via confirmAccepted", workErr)
	}
	if !dropped.Load() {
		t.Fatal("test did not drop PostgreSQL COMMIT reply in Tx 2")
	}
	s.assertSQL(t, `SELECT d.status='accepted' AND d.provider_replayed=false
		AND d.provider_message_id IS NOT NULL AND d.last_error_code IS NULL AND d.attempt_count=1
		AND j.state='completed' AND j.attempt=1
		FROM app.mail_deliveries d JOIN app.river_job j ON j.id=$2
		WHERE d.delivery_id=$1`, lostTx2Del, jobID)
	s.assertProviderCalls(t, lostTx2Del, 1)
}
