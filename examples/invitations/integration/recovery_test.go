//go:build integration

package integration_test

import (
	"context"
	"errors"
	"maps"
	"net/http"
	netmail "net/mail"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/examples/invitations/internal/notice"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/jobs/intent"
	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/examples/invitations/jobs/producer"
	platform "example.com/backend/internal/platform/jobs"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/mail/smtp"
	"example.com/backend/internal/platform/mail/smtp/smtptest"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestInvitationRequiresNewMail(t *testing.T) {
	s := newDispatchSuite(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	admin := s.admin

	provider, trust, profile := invitationIssuer(t)
	team, account := uuid.New().String(), uuid.New().String()
	_, err := admin.Exec(ctx, "INSERT INTO app.invitation_accounts VALUES ($1,'admin',$2)", provider.Issuer, account)
	check(t, err)
	_, err = admin.Exec(ctx, `INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
		VALUES ($1,$2,true,true,true)`, team, account)
	check(t, err)
	opened, err := svc.WithMail(producer.Attach).Open(s.app)
	check(t, err)
	t.Cleanup(opened.Close)
	check(t, opened.CheckStartup(ctx))
	service, err := newServiceContext(4096, trust, profile, team, opened.Service())
	check(t, err)
	api := mountInvitations(t, service, opened.Ready, new(atomic.Int32))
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

	first := create(t, api, invite(uuid.New().String(), payload))
	var delivery string
	check(t, admin.QueryRow(ctx, "SELECT delivery_id FROM app.mail_deliveries WHERE source_id=$1", first).Scan(&delivery))
	s.mailSrv.queue(delivery, stubMailAction{status: 422, errorName: "validation_error"})
	s.runUntil(t, s.client, "SELECT status='failed' AND last_error_code='mail_permanent' FROM app.mail_deliveries WHERE delivery_id=$1", delivery)
	if s.mailSrv.callsFor(delivery) != 1 {
		t.Fatal("expected provider rejection")
	}
	send(t, api, request(t, api, "GET", "/readyz", ""), http.StatusOK, "")
	_, err = admin.Exec(ctx, "CREATE UNIQUE INDEX one_notice_per_kind ON app.mail_deliveries (source_kind)")
	check(t, err)
	defer func() {
		cleanCtx, cleanCancel := cleanupCtx(t)
		defer cleanCancel()
		if _, err := admin.Exec(cleanCtx, "DROP INDEX IF EXISTS app.one_notice_per_kind"); err != nil {
			t.Errorf("restore test database: %v", err)
		}
	}()
	next := uuid.New().String()
	reader := oteltest.RecordMetrics(t)
	send(t, api, invite(next, changed), http.StatusServiceUnavailable, "dependency_unavailable")
	checkState(1)
	_, err = admin.Exec(ctx, "DROP INDEX app.one_notice_per_kind")
	check(t, err)
	id := create(t, api, invite(next, changed))
	if replay := create(t, api, invite(next, changed)); replay != id {
		t.Fatalf("replay after rollback returned %q, want %q", replay, id)
	}
	checkState(2)
	outcomes := map[string]int64{}
	for _, p := range oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total") {
		op, _ := p.Attributes.Value("operation")
		outcome, _ := p.Attributes.Value("op_outcome")
		if op.AsString() != "invitations.create" {
			t.Fatalf("unexpected operation %q", op.AsString())
		}
		outcomes[outcome.AsString()] += p.Value
	}
	if !maps.Equal(outcomes, map[string]int64{"aborted": 1, "created": 1, "replayed": 1}) {
		t.Fatalf("idempotency outcomes after failed enqueue, retry and replay = %v", outcomes)
	}
}

type dispatchSuite struct {
	cluster    *pgtest.Cluster
	admin      *pgx.Conn
	app        *pgxpool.Pool
	pool       *pgxpool.Pool
	enqueue    svc.EnqueueMailTx
	mailSrv    *resendStub
	client     *resend.Client
	mailWorker resendworker.Local
	logs       *probe.SyncBuffer
}

func newDispatchSuite(t *testing.T) *dispatchSuite {
	t.Helper()
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../jobs")

	admin := connectConn(t, cluster.AdminDSN("invitations"))
	app := openPool(t, "invitations", cluster.Config("invitations_app"))
	pool := openWorkerPool(t, "invitations", cluster.Config("invitations_worker"))
	enqueue := openProducer(t, app, producer.Attach)

	mailSrv := startResendStub(t)
	client := newResendClient(t, mailSrv.config("Invitations <no-reply@example.test>"))
	logs := captureLogs(t)

	return &dispatchSuite{
		cluster: cluster,
		admin:   admin,
		app:     app,
		pool:    pool,
		enqueue: enqueue,
		mailSrv: mailSrv,
		client:  client,
		mailWorker: resendworker.Local{
			CheckAccess: prepare.CheckSourceAccess,
			PrepareTx:   prepare.Prepare,
		},
		logs: logs,
	}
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
	if _, err := s.admin.Exec(cleanCtx, query, args...); err != nil {
		t.Errorf("restore test database: %v", err)
	}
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

func (s *dispatchSuite) runUntil(t *testing.T, sender mailworker.Sender, cond string, args ...any) {
	t.Helper()
	var ok bool
	check(t, s.admin.QueryRow(t.Context(), cond, args...).Scan(&ok))
	if ok {
		return
	}
	done, errFn, stopRun := startBackground(t, t.Context(), func(runCtx context.Context) error {
		return s.mailWorker.Run(runCtx, s.pool, sender, 2, 2*time.Second)
	})
	awaitSQLOrDone(t, t.Context(), s.admin, done, errFn, 15*time.Second, 15*time.Millisecond, cond, args...)
	check(t, stopRun())
}

func TestInvitationDispatch(t *testing.T) {
	s := newDispatchSuite(t)
	t.Run("schemaAndAccessGuards", s.testSchemaAndAccessGuards)
	t.Run("smtpDispatch", s.testSMTPDispatch)
	t.Run("coreDispatchOutcomesAndRetries", s.testCoreDispatchOutcomesAndRetries)
	t.Run("changedPayloadAfterLostReply", s.testChangedPayloadAfterLostReply)
	t.Run("expiresDuringPreparation", s.testExpiresDuringPreparation)
	t.Run("renderFailureAndInvalidReply", s.testRenderFailureAndInvalidReply)
	t.Run("prepareCallbackErrors", s.testPrepareCallbackErrors)
	t.Run("remotePrepareAfterPoolWait", s.testRemotePrepareAfterPoolWait)
	t.Run("nonFiniteSendBy", s.testNonFiniteSendBy)
	t.Run("retryAfterSurvivesAttemptWriteFailure", s.testRetryAfterWriteFailure)
}

func (s *dispatchSuite) testRetryAfterWriteFailure(t *testing.T) {
	ctx := t.Context()
	id := s.createInvitation(t, uuid.New().String(), "limited@example.test")
	var jobID int64
	check(t, s.admin.QueryRow(ctx, "SELECT id FROM app.river_job WHERE args->>'delivery_id'=$1", id).Scan(&jobID))
	job := &river.Job[mailenqueue.Args]{JobRow: &rivertype.JobRow{ID: jobID}, Args: mailenqueue.Args{DeliveryID: id}}
	worker := mailworker.Worker{
		Pool: s.pool, Sender: s.client,
		Prepare: func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
			return mailworker.Ready("limited@example.test", mailtemplate.Rendered{Subject: "Welcome", Text: "Hello", HTML: "<p>Hello</p>"}), nil
		},
	}
	s.mailSrv.queue(id, stubMailAction{status: 429, errorName: "rate_limit_exceeded", retryAfter: "60"})
	lock, err := s.admin.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, lock) }()
	_, err = lock.Exec(ctx, "SELECT FROM app.mail_deliveries WHERE delivery_id=$1 FOR UPDATE", id)
	check(t, err)
	earliest := time.Now().Add(time.Minute)
	err = worker.Work(ctx, job)
	if err == nil || worker.NextRetry(job).Before(earliest) || s.mailSrv.callsFor(id) != 1 {
		t.Fatalf("failed attempt write returned %v with next retry %v", err, worker.NextRetry(job))
	}
	check(t, lock.Rollback(ctx))
	s.assertSQL(t, "SELECT status='pending' AND attempt_count=0 FROM app.mail_deliveries WHERE delivery_id=$1", id)
}

func (s *dispatchSuite) testSMTPDispatch(t *testing.T) {
	srv := smtptest.Start(t, smtptest.ImplicitTLS, "")
	client, err := smtp.New(smtp.Config{
		Host: "127.0.0.1", Port: srv.Port, ImplicitTLS: true,
		CAFile: srv.CAFile, From: "sender@example.test",
	})
	check(t, err)
	revoked := uuid.New().String()
	cancelled := s.createInvitation(t, revoked, "revoked-smtp@example.test")
	s.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", revoked)
	s.runUntil(t, client, `SELECT status='cancelled' AND last_error_code='revoked' AND attempt_count=0
		FROM app.mail_deliveries WHERE delivery_id=$1`, cancelled)
	if len(srv.Messages()) != 0 {
		t.Fatal("SMTP received a revoked invitation")
	}

	for _, tc := range []struct {
		name string
		want int
	}{
		{"success", 1},
		{"lostReplyAfterDATA", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := len(srv.Messages())
			if tc.want == 2 {
				srv.DropNextReply()
			}
			id := s.createInvitation(t, uuid.New().String(), "smtp@example.test")
			s.runUntil(t, client, `SELECT EXISTS(
				SELECT FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id
				WHERE d.delivery_id=$1 AND d.status='sent' AND j.state='completed')`, id)
			messages := srv.Messages()[before:]
			if len(messages) != tc.want {
				t.Fatalf("SMTP accepted %d messages, want %d", len(messages), tc.want)
			}
			wantID := id + "@example.test"
			for _, raw := range messages {
				msg, err := netmail.ReadMessage(strings.NewReader(raw))
				check(t, err)
				if msg.Header.Get("Message-ID") != "<"+wantID+">" {
					t.Fatal("SMTP Message-ID does not match the delivery and sender domain")
				}
			}
			s.assertSQL(t, `SELECT provider_name='smtp' AND provider_message_id=$2 AND attempt_count=$3 AND last_error_code IS NULL
				FROM app.mail_deliveries WHERE delivery_id=$1`, id, wantID, tc.want)
		})
	}
}

func (s *dispatchSuite) testChangedPayloadAfterLostReply(t *testing.T) {
	id := s.createInvitation(t, uuid.New().String(), "drift@example.test")
	s.mailSrv.queue(id, stubMailAction{dropAfterAccept: true})
	drift := *s
	var prepared atomic.Int32
	drift.mailWorker.PrepareTx = func(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
		p, err := prepare.Prepare(ctx, tx, d)
		if d.ID == id && prepared.Add(1) > 1 {
			p = p.WithReplyTo("changed@example.test")
		}
		return p, err
	}
	drift.runUntil(t, s.client, `SELECT status <> 'pending' FROM app.mail_deliveries WHERE delivery_id=$1`, id)
	if _, ok := s.mailSrv.byKey(id); !ok || s.mailSrv.callsFor(id) != 2 {
		t.Fatal("expected acceptance followed by one retry with the original key")
	}
	s.assertSQL(t, `SELECT status='failed' AND provider_message_id IS NULL AND attempt_count=2
		AND last_error_code='mail_permanent' FROM app.mail_deliveries WHERE delivery_id=$1`, id)
}

func (s *dispatchSuite) testExpiresDuringPreparation(t *testing.T) {
	id := s.createInvitation(t, uuid.New().String(), "expires@example.test")
	var prepared atomic.Bool
	slow := *s
	slow.mailWorker.PrepareTx = func(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
		p, err := prepare.Prepare(ctx, tx, d)
		if err != nil {
			return p, err
		}
		var now, deadline time.Time
		if err := tx.QueryRow(ctx, "SELECT clock_timestamp(), send_by FROM app.mail_deliveries WHERE delivery_id=$1", d.ID).Scan(&now, &deadline); err != nil {
			return p, err
		}
		select {
		case <-ctx.Done():
			return p, ctx.Err()
		case <-time.After(deadline.Sub(now)):
			prepared.Store(true)
			return p, nil
		}
	}
	s.exec(t, "UPDATE app.mail_deliveries SET send_by=clock_timestamp()+interval '1 second' WHERE delivery_id=$1", id)
	slow.runUntil(t, slow.client, "SELECT status <> 'pending' FROM app.mail_deliveries WHERE delivery_id=$1", id)
	if !prepared.Load() || s.mailSrv.callsFor(id) != 0 {
		t.Fatalf("prepared=%t, provider calls=%d, want prepared with no send", prepared.Load(), s.mailSrv.callsFor(id))
	}
	s.assertSQL(t, `SELECT status='cancelled' AND last_error_code='expired' AND attempt_count=0
		FROM app.mail_deliveries WHERE delivery_id=$1`, id)
}

func (s *dispatchSuite) testRemotePrepareAfterPoolWait(t *testing.T) {
	ctx := t.Context()
	id := s.createInvitation(t, uuid.New().String(), "waiting@example.test")
	var jobID int64
	check(t, s.admin.QueryRow(ctx, "SELECT id FROM app.river_job WHERE args->>'delivery_id'=$1", id).Scan(&jobID))
	cfg := s.pool.Config()
	cfg.MaxConns = 1
	var delayed atomic.Bool
	cfg.PrepareConn = func(ctx context.Context, _ *pgx.Conn) (bool, error) {
		if delayed.Swap(true) {
			return true, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(time.Second):
		}
		_, err := s.admin.Exec(ctx, "UPDATE app.mail_deliveries SET send_by=clock_timestamp()+interval '500 milliseconds' WHERE delivery_id=$1", id)
		return true, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	defer pool.Close()
	w := mailworker.Worker{
		Pool:   pool,
		Sender: s.client,
		Prepare: func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
			if pool.Stat().AcquiredConns() != 0 {
				t.Fatal("remote preparation holds a database connection")
			}
			return mailworker.Retry(mailworker.ErrRecipientMissing), nil
		},
	}
	err = w.Work(ctx, &river.Job[mailenqueue.Args]{JobRow: &rivertype.JobRow{ID: jobID}, Args: mailenqueue.Args{DeliveryID: id}})
	if !errors.Is(err, mailworker.ErrRecipientMissing) {
		t.Fatalf("eligible delivery after checkout returned %v, want preparation retry", err)
	}
	s.assertSQL(t, "SELECT status='pending' AND attempt_count=1 FROM app.mail_deliveries WHERE delivery_id=$1", id)
}

func (s *dispatchSuite) testNonFiniteSendBy(t *testing.T) {
	ctx := t.Context()
	id := s.createInvitation(t, uuid.New().String(), "deadline@example.test")
	var jobID int64
	check(t, s.admin.QueryRow(ctx, "SELECT id FROM app.river_job WHERE args->>'delivery_id'=$1", id).Scan(&jobID))
	job := &river.Job[mailenqueue.Args]{JobRow: &rivertype.JobRow{ID: jobID}, Args: mailenqueue.Args{DeliveryID: id}}
	prepared := false
	w := mailworker.Worker{
		Pool:   s.pool,
		Sender: s.client,
		Prepare: func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
			prepared = true
			return mailworker.Retry(mailworker.ErrRecipientMissing), nil
		},
	}

	s.exec(t, "UPDATE app.mail_deliveries SET send_by='infinity' WHERE delivery_id=$1", id)
	err := w.Work(ctx, job)
	if scan, ok := errors.AsType[pgx.ScanArgError](err); !ok || scan.FieldName != "send_by" || prepared {
		t.Fatalf("infinite deadline: prepared=%v err=%v, want send_by scan failure before preparation", prepared, err)
	}
	s.assertSQL(t, "SELECT status='pending' AND attempt_count=0 FROM app.mail_deliveries WHERE delivery_id=$1", id)

	s.exec(t, "UPDATE app.mail_deliveries SET send_by=now()+interval '1 hour' WHERE delivery_id=$1", id)
	if err := w.Work(ctx, job); !errors.Is(err, mailworker.ErrRecipientMissing) || !prepared {
		t.Fatalf("finite deadline: prepared=%v err=%v, want preparation retry", prepared, err)
	}
}

func (s *dispatchSuite) testPrepareCallbackErrors(t *testing.T) {
	ctx := t.Context()
	deliveryID := s.createInvitation(t, uuid.New().String(), "prepare-error@example.test")
	var jobID int64
	check(t, s.admin.QueryRow(ctx, "SELECT id FROM app.river_job WHERE args->>'delivery_id'=$1", deliveryID).Scan(&jobID))
	job := &river.Job[mailenqueue.Args]{
		JobRow: &rivertype.JobRow{ID: jobID},
		Args:   mailenqueue.Args{DeliveryID: deliveryID},
	}
	sourceErr := errors.New("source callback failed")

	local := &mailworker.Worker{
		Pool:   s.pool,
		Sender: s.client,
		PrepareTx: func(ctx context.Context, tx pgx.Tx, d mailworker.Delivery) (mailworker.Prepared, error) {
			_, err := tx.Exec(ctx, "UPDATE app.mail_deliveries SET last_error_code='mail_retryable' WHERE delivery_id=$1", d.ID)
			if err != nil {
				return mailworker.Prepared{}, err
			}
			return mailworker.Retry(mailworker.ErrRecipientMissing), sourceErr
		},
	}
	if err := local.Work(ctx, job); !errors.Is(err, sourceErr) {
		t.Fatalf("local Work error = %v, want %v", err, sourceErr)
	}
	s.assertSQL(t, `SELECT status='pending' AND attempt_count=0 AND last_error_code IS NULL
		FROM app.mail_deliveries WHERE delivery_id=$1`, deliveryID)

	local.PrepareTx = func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
		return mailworker.Prepared{}, nil
	}
	job.Args.RetryAt = time.Now().Add(time.Hour)
	if err := local.Work(ctx, job); err == nil || !local.NextRetry(job).IsZero() {
		t.Fatalf("empty preparation returned %v with retry at %v", err, local.NextRetry(job))
	}
	s.assertSQL(t, "SELECT status='pending' AND attempt_count=0 FROM app.mail_deliveries WHERE delivery_id=$1", deliveryID)

	remote := &mailworker.Worker{
		Pool:   s.pool,
		Sender: s.client,
		Prepare: func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
			return mailworker.Retry(mailworker.ErrRecipientMissing), sourceErr
		},
	}
	if err := remote.Work(ctx, job); !errors.Is(err, mailworker.ErrSourceUnavailable) {
		t.Fatalf("remote Work error = %v, want %v", err, mailworker.ErrSourceUnavailable)
	}
	if !remote.NextRetry(job).IsZero() {
		t.Fatal("source failure without a provider delay should use River's retry policy")
	}
	s.assertSQL(t, `SELECT status='pending' AND attempt_count=1 AND last_error_code='mail_source_unavailable'
		AND river_job_id=$2 FROM app.mail_deliveries WHERE delivery_id=$1`, deliveryID, jobID)
	if s.mailSrv.callsFor(deliveryID) != 0 {
		t.Fatal("prepare error contacted provider")
	}
}

func (s *dispatchSuite) testSchemaAndAccessGuards(t *testing.T) {
	ctx := t.Context()
	jobsVerify, err := os.ReadFile("../jobs/verify.sql")
	check(t, err)
	expect(t, s.admin, string(jobsVerify))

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
	if err := s.enqueue(ctx, tx, notice.Initial(rollbackID)); err == nil {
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
		opRef         = "0123456789abcdef"
		active        = "044bd3a3-4f66-4776-868f-258e951ef287"
		revoked       = "f8106eae-a464-4341-b453-6148ab417382"
		expired       = "6a73beed-d798-47d1-8105-42ed3eeae3fc"
		lostReply     = "7e5cd30f-cea4-4c33-9bbc-247cd68a0522"
		rejected422   = "ae5cd30f-cea4-4c33-9bbc-247cd68a0525"
		retry429      = "be5cd30f-cea4-4c33-9bbc-247cd68a0526"
		concurrent409 = "de5cd30f-cea4-4c33-9bbc-247cd68a0528"
		exhaustedID   = "ee5cd30f-cea4-4c33-9bbc-247cd68a0529"
	)

	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01"
	traced := trace.ContextWithSpanContext(ctx, correlation.ParseTraceparent(parent))
	activeDelivery := createInvitationWithMail(t, correlation.WithOperationRef(traced, opRef), s.app, s.admin, s.enqueue, active, "active@example.test")
	s.assertSQL(t, `SELECT metadata->>'op_ref'=$1 AND metadata->>'traceparent'=$2 FROM app.river_job WHERE args->>'delivery_id'=$3`, opRef, parent, activeDelivery)
	inserter, err := jobenqueue.NewInserter()
	check(t, err)
	txDup, err := s.app.Begin(ctx)
	check(t, err)
	defer func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		_ = postgres.Rollback(cleanCtx, txDup)
	}()
	created, err := mailenqueue.RecordTx(ctx, txDup, inserter, intent.DeliverySpec(notice.Initial(active), time.Now().UTC()))
	check(t, err)
	if created {
		t.Fatal("duplicate delivery key created another invitation email")
	}
	check(t, txDup.Commit(ctx))
	s.assertSQL(t, `SELECT count(*)=1 AND bool_and(delivery_key='invitation:'||source_id::text
		AND source_kind='invitation' AND template_name='invitation' AND template_version=1)
		FROM app.mail_deliveries WHERE source_id=$1`, active)

	revokedDelivery := s.createInvitation(t, revoked, "revoked@example.test")
	expiredDelivery := s.createInvitation(t, expired, "expired@example.test")
	lostDelivery := s.createInvitation(t, lostReply, "lost@example.test")
	rejectedDelivery := s.createInvitation(t, rejected422, "bad-422@example.test")
	retryDelivery := s.createInvitation(t, retry429, "retry@example.test")
	concurrentDelivery := s.createInvitation(t, concurrent409, "concurrent@example.test")
	exhaustedDelivery := s.createInvitation(t, exhaustedID, "exhausted@example.test")

	s.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", revoked)
	s.exec(t, "UPDATE app.mail_deliveries SET send_by=now() - interval '1 second' WHERE delivery_id=$1", expiredDelivery)
	s.exec(t, "UPDATE app.river_job SET max_attempts=1 WHERE args->>'delivery_id'=$1", exhaustedDelivery)

	s.mailSrv.queue(lostDelivery, stubMailAction{dropAfterAccept: true})
	s.mailSrv.queue(rejectedDelivery, stubMailAction{status: 422, errorName: "validation_error"})
	s.mailSrv.queue(retryDelivery, stubMailAction{status: 429, errorName: "rate_limit_exceeded", retryAfter: "1"})
	s.mailSrv.queue(concurrentDelivery, stubMailAction{status: 409, errorName: "concurrent_idempotent_requests"})
	s.mailSrv.queue(exhaustedDelivery, stubMailAction{status: 500, errorName: "application_error"})

	s.runUntil(t, s.client, `SELECT (SELECT status='sent' FROM app.mail_deliveries WHERE delivery_id=$1)
		AND (SELECT status='cancelled' AND last_error_code='revoked' FROM app.mail_deliveries WHERE delivery_id=$2)
		AND (SELECT status='cancelled' AND last_error_code='expired' FROM app.mail_deliveries WHERE delivery_id=$3)
		AND (SELECT status='failed' AND last_error_code='mail_permanent' FROM app.mail_deliveries WHERE delivery_id=$4)
		AND (SELECT status='sent' AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$5)
		AND (SELECT state='discarded' FROM app.river_job WHERE args->>'delivery_id'=$6)
		AND (SELECT state IN ('retryable', 'completed') AND attempt>=1 FROM app.river_job WHERE args->>'delivery_id'=$7)
		AND (SELECT state IN ('retryable', 'completed') AND attempt>=1 FROM app.river_job WHERE args->>'delivery_id'=$8)`,
		activeDelivery, revokedDelivery, expiredDelivery, rejectedDelivery, retryDelivery, exhaustedDelivery, lostDelivery, concurrentDelivery)

	storedActive, ok := s.mailSrv.byKey(activeDelivery)
	if !ok || len(storedActive.To) != 1 || storedActive.To[0] != "active@example.test" ||
		storedActive.Headers["X-Entity-Ref-ID"] != activeDelivery ||
		!strings.Contains(storedActive.Text, active) || !strings.Contains(storedActive.HTML, active) {
		t.Fatalf("unexpected active stored email: %+v", storedActive)
	}
	if s.mailSrv.callsFor(revokedDelivery) != 0 || s.mailSrv.callsFor(expiredDelivery) != 0 {
		t.Fatal("revoked or expired delivery contacted provider")
	}

	s.exec(t, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id' IN ($1, $2) AND state='retryable'`, lostDelivery, concurrentDelivery)
	s.runUntil(t, s.client, `SELECT (SELECT status='sent' AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$1)
		AND (SELECT status='sent' AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$2)`,
		lostDelivery, concurrentDelivery)
	accepted, ok := s.mailSrv.byKey(lostDelivery)
	if !ok || s.mailSrv.callsFor(lostDelivery) != 2 || s.mailSrv.callsFor(activeDelivery) != 1 {
		t.Fatal("expected two POSTs with the lost delivery key and one for the normal delivery")
	}
	s.assertSQL(t, `SELECT provider_name='resend' AND provider_message_id=$2 AND last_error_code IS NULL
		FROM app.mail_deliveries WHERE delivery_id=$1`, lostDelivery, accepted.ID)

	if !strings.Contains(s.logs.String(), `"op_ref":"`+opRef+`"`) || !strings.Contains(s.logs.String(), `"job_id":`) {
		t.Fatalf("missing correlated op_ref or job_id in river attempt logs: %s", s.logs.String())
	}

	var replayJobID int64
	check(t, s.admin.QueryRow(ctx, `INSERT INTO app.river_job (kind,queue,args,max_attempts)
		VALUES ($1,'mail',jsonb_build_object('delivery_id',$2::text),1) RETURNING id`, mailenqueue.Kind, revokedDelivery).Scan(&replayJobID))
	s.runUntil(t, s.client, `SELECT state='completed' FROM app.river_job WHERE id=$1`, replayJobID)
	if s.mailSrv.callsFor(revokedDelivery) != 0 {
		t.Fatal("replayed cancelled job contacted provider")
	}
	s.assertSQL(t, `SELECT NOT EXISTS (
		SELECT FROM app.river_job, unnest(errors) AS e
		WHERE e::text LIKE '%@example.test%' OR e::text LIKE '%`+s.mailSrv.apiKey+`%'
	)`)
}

func (s *dispatchSuite) testRenderFailureAndInvalidReply(t *testing.T) {
	const (
		renderFailID = "7e5cd30f-cea4-4c33-9bbc-247cd68a0537"
		invalid200ID = "6e5cd30f-cea4-4c33-9bbc-247cd68a0536"
	)
	renderDelivery := s.createInvitation(t, renderFailID, "render@example.test")
	inv200Delivery := s.createInvitation(t, invalid200ID, "inv200@example.test")

	s.exec(t, "UPDATE app.mail_deliveries SET template_version=99 WHERE delivery_id=$1", renderDelivery)
	s.mailSrv.queue(inv200Delivery, stubMailAction{invalidJSON200: true})

	s.runUntil(t, s.client, `SELECT (SELECT status='failed' AND last_error_code='mail_render_failed' FROM app.mail_deliveries WHERE delivery_id=$1)
		AND (SELECT status='pending' AND attempt_count=1 AND last_error_code='mail_retryable' FROM app.mail_deliveries WHERE delivery_id=$2)`,
		renderDelivery, inv200Delivery)

	if s.mailSrv.callsFor(renderDelivery) != 0 {
		t.Fatal("render failure contacted provider")
	}
	s.assertSQL(t, `SELECT state='cancelled' AND attempt=1 AND errors[1]->>'error'='JobCancelError: mail_render_failed'
		FROM app.river_job WHERE args->>'delivery_id'=$1`, renderDelivery)

	s.exec(t, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1`, inv200Delivery)
	s.runUntil(t, s.client, `SELECT status='sent' AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$1`, inv200Delivery)
}
