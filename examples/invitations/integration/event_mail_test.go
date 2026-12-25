//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"

	"example.com/backend/examples/invitations/events/contract"
	mailsub "example.com/backend/examples/invitations/events/mail/subscriber"
	mailwkr "example.com/backend/examples/invitations/events/mail/worker"
	"example.com/backend/examples/invitations/events/producer"
	relayworker "example.com/backend/examples/invitations/events/worker"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/internal/types"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/examples/invitations/rpc/mailserver"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/resend"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/mtls"
	identitytest "example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

type eventMailSuite struct {
	cluster        *pgtest.Cluster
	brokerSrv      *broker.Server
	mailSrv        *mailtest.Server
	invAdmin       *pgx.Conn
	mailAdmin      *pgx.Conn
	invAppPool     *pgxpool.Pool
	invWorkerPool  *pgxpool.Pool
	mailWorkerPool *pgxpool.Pool
	apiServer      *httptest.Server
	adminToken     string
	certDir        string
	rpcAddr        string
	sourceBin      string
	sourceCfgPath  string
	rpcServer      *probe.Process
	workerConn     *grpc.ClientConn
	sourceClient   invmailv1.InvitationsMailServiceClient
	publisher      *jetstream.Client
	recovery       *jetstream.Client
	resendClient   *resend.Client
	mailRunner     runner.Subscriber
	generation     string
}

func newEventMailSuite(t *testing.T) *eventMailSuite {
	t.Helper()
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../events")
	provisionMailDB(t, cluster)

	invAdmin := connectConn(t, cluster.AdminDSN("invitations"))
	mailAdmin := connectConn(t, cluster.AdminDSN("mail"))
	invAppPool := openPool(t, "invitations", cluster.Config("invitations_app"))
	invWorkerPool := openWorkerPool(t, "invitations", cluster.Config("invitations_worker"))
	mailWorkerPool := openWorkerPool(t, "mail", cluster.Config("mail_worker"))

	issuer := identitytest.New(t, "team-web", "team-api", "invitations.get invitations.create")
	teamID := uuid.New().String()
	accountID := uuid.New().String()
	_, err := invAdmin.Exec(t.Context(), "INSERT INTO app.invitation_accounts VALUES ($1,'admin',$2)", issuer.Issuer, accountID)
	check(t, err)
	_, err = invAdmin.Exec(t.Context(), `INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
		VALUES ($1,$2,true,true,true)`, teamID, accountID)
	check(t, err)

	trust, err := identity.NewTrust(identity.Config{
		Issuer: issuer.Issuer, Roots: issuer.Roots, Now: issuer.Now,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second, MaxBytes: 65536,
	})
	check(t, err)
	t.Cleanup(trust.Close)

	enqueueEvent, err := producer.New()
	check(t, err)
	invSvc := svc.Invitations{
		DB:                invAppPool,
		AfterCreate:       enqueueEvent,
		DeliveryAccessSQL: producer.AccessSQL,
	}
	check(t, invSvc.CheckStartup(t.Context()))
	serviceCtx, err := newServiceContext(4096, trust, identity.Profile{ClientID: "team-web", Audience: "team-api"}, teamID, invSvc)
	check(t, err)
	apiServer := mountInvitations(t, serviceCtx, invSvc.Ready, new(atomic.Int32))
	adminToken := issuer.Access(t, "admin", "s1", "team-api")

	certDir := t.TempDir()
	check(t, mtls.WriteServer(certDir, "invitations-mail.test", time.Now(), "mail-worker.test", "intruder.test"))
	rpcAddr := freeAddress(t)
	sourceBin := buildBinary(t, certDir, "mail-source", "../events/cmd/mail-source")
	sourceCfgPath := writeJSONFile(t, certDir, "mail-source.yaml", mailserver.Config{
		Postgres: cluster.Config("invitations_app"),
		RPC: mailserver.ServerConfig{
			Server: local.Server{ListenOn: rpcAddr, TimeoutMillis: 2000, MaxBytes: 64 << 10, MaxConcurrent: 8, ShutdownWaitMillis: 5000},
			TLS: peer.TLS{
				CAFile:   filepath.Join(certDir, "ca.pem"),
				CertFile: filepath.Join(certDir, "server.pem"),
				KeyFile:  filepath.Join(certDir, "server.key"),
			},
			AllowedPeers: []string{"mail-worker.test"},
		},
	})

	brokerSrv := broker.StartInvitations(t)
	mailSrv := mailtest.Start(t)
	resendClient := newResendClient(t, mailSrv.Config("Invitations <no-reply@example.test>"))

	s := &eventMailSuite{
		cluster:        cluster,
		brokerSrv:      brokerSrv,
		mailSrv:        mailSrv,
		invAdmin:       invAdmin,
		mailAdmin:      mailAdmin,
		invAppPool:     invAppPool,
		invWorkerPool:  invWorkerPool,
		mailWorkerPool: mailWorkerPool,
		apiServer:      apiServer,
		adminToken:     adminToken,
		certDir:        certDir,
		rpcAddr:        rpcAddr,
		sourceBin:      sourceBin,
		sourceCfgPath:  sourceCfgPath,
		publisher:      connect(t, brokerSrv, broker.Publisher),
		recovery:       connect(t, brokerSrv, broker.Recovery),
		resendClient:   resendClient,
		mailRunner: runner.Subscriber{
			Owner:       "mail",
			ServiceName: "mail-subscriber",
			Stream:      contract.Stream,
			Subject:     contract.Created.Subject,
			CheckAccess: mailsub.CheckAccess,
			Apply:       func(string) (inbox.Apply, error) { return mailsub.NewApply() },
		},
		generation: uuid.New().String(),
	}

	s.rpcServer = s.startMailRPC(t)
	workerConn, err := rpcclient.ConnectWorkerTLS("invitations", 64<<10,
		rpcclient.Target{Target: rpcAddr, TimeoutMillis: 1500},
		peer.TLS{
			CAFile:   filepath.Join(certDir, "ca.pem"),
			CertFile: filepath.Join(certDir, "mail-worker.test.pem"),
			KeyFile:  filepath.Join(certDir, "mail-worker.test.key"),
		},
		"invitations-mail.test",
	)
	check(t, err)
	t.Cleanup(func() { _ = workerConn.Close() })
	s.workerConn = workerConn
	s.sourceClient = invmailv1.NewInvitationsMailServiceClient(workerConn)

	readyCtx, finishStartup := context.WithTimeout(t.Context(), 10*time.Second)
	defer finishStartup()
	awaitCondOrDone(t, readyCtx, "mail RPC ready", s.rpcServer.Done(), s.rpcServer.Wait, func() bool {
		return rpcclient.Ready(readyCtx, s.workerConn)
	})
	return s
}

func (s *eventMailSuite) startMailRPC(t *testing.T) *probe.Process {
	t.Helper()
	return probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 6 * time.Second}, s.sourceBin, "-f", s.sourceCfgPath)
}

func (*eventMailSuite) stopProc(t *testing.T, p *probe.Process) string {
	t.Helper()
	if err := p.Stop(); err != nil {
		t.Fatalf("child process exited with error: %v\n%s", err, p.Output())
	}
	return p.Output()
}

func (s *eventMailSuite) mailRunnerConfig() runner.Config {
	return runner.Config{
		Postgres:        s.cluster.Config("mail_worker"),
		JetStream:       s.brokerSrv.Config(broker.MailSubscriber),
		LogicalConsumer: mailsub.LogicalConsumer,
		Durable:         mailsub.DefaultDurable,
		Generation:      s.generation,
	}
}

func (s *eventMailSuite) postInvitation(t *testing.T, idemKey, recipient string) string {
	t.Helper()
	body, err := json.Marshal(types.CreateInvitationRequest{Email: new(recipient)})
	check(t, err)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, s.apiServer.URL+"/v1/invitations", bytes.NewReader(body))
	check(t, err)
	req.Header.Set("Authorization", "Bearer "+s.adminToken)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", `"`+idemKey+`"`)
	resp, err := s.apiServer.Client().Do(req)
	check(t, err)
	defer resp.Body.Close()
	var created struct {
		ID string `json:"id"`
	}
	if resp.StatusCode != http.StatusCreated || json.UnmarshalRead(resp.Body, &created) != nil ||
		resp.Header.Get("Location") != "/v1/invitations/"+created.ID {
		t.Fatalf("POST /v1/invitations status=%d loc=%q id=%q", resp.StatusCode, resp.Header.Get("Location"), created.ID)
	}
	return created.ID
}

func (s *eventMailSuite) eventIDFor(t *testing.T, invID string) string {
	t.Helper()
	var eventID string
	check(t, s.invAdmin.QueryRow(t.Context(), `SELECT args->>'event_id' FROM app.river_job
		WHERE queue='publish' AND args#>>'{immutable_attributes,ce-subject,0}'=$1`, invID).Scan(&eventID))
	return eventID
}

func (s *eventMailSuite) deliveryIDFor(t *testing.T, invID string) string {
	t.Helper()
	var d string
	check(t, s.mailAdmin.QueryRow(t.Context(), "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", invID).Scan(&d))
	return d
}

func (s *eventMailSuite) runRelayUntil(t *testing.T, cond string, args ...any) {
	t.Helper()
	done, errFn, stopRun := startBackground(t, t.Context(), func(runCtx context.Context) error {
		return relayworker.Run(runCtx, s.invWorkerPool, s.publisher.Publish)
	})
	awaitSQLOrDone(t, t.Context(), s.invAdmin, done, errFn, 15*time.Second, 25*time.Millisecond, cond, args...)
	check(t, stopRun())
}

func (s *eventMailSuite) runSubscriberUntil(t *testing.T, cond string, args ...any) {
	t.Helper()
	done, errFn, stopRun := startBackground(t, t.Context(), func(runCtx context.Context) error {
		return s.mailRunner.Run(runCtx, s.mailRunnerConfig())
	})
	awaitSQLOrDone(t, t.Context(), s.mailAdmin, done, errFn, 15*time.Second, 25*time.Millisecond, cond, args...)
	check(t, stopRun())
}

func (s *eventMailSuite) runMailWorkerUntil(t *testing.T, cond string, args ...any) {
	t.Helper()
	done, errFn, stopRun := startBackground(t, t.Context(), func(runCtx context.Context) error {
		return mailwkr.Run(runCtx, s.mailWorkerPool, s.resendClient, s.sourceClient, 2, 1500*time.Millisecond, 2*time.Second)
	})
	awaitSQLOrDone(t, t.Context(), s.mailAdmin, done, errFn, 15*time.Second, 25*time.Millisecond, cond, args...)
	check(t, stopRun())
}

func TestInvitationEventMailDelivery(t *testing.T) {
	s := newEventMailSuite(t)
	t.Run("schemaAndBoundaryAccess", s.testSchemaAndBoundaryAccess)
	t.Run("happyPathMatchAndUnlockedPrepare", s.testHappyPathMatchAndUnlockedPrepare)
	t.Run("specConflictQuarantine", s.testSpecConflictQuarantine)
	t.Run("sourceOutageAndRecoveryCLI", s.testSourceOutageAndRecoveryCLI)
	t.Run("revokedAndMissingInvitations", s.testRevokedAndMissingInvitations)
	t.Run("subscriberAndWorkerBinaries", s.testSubscriberAndWorkerBinaries)
}

func (s *eventMailSuite) testSchemaAndBoundaryAccess(t *testing.T) {
	ctx := t.Context()
	invVerify, err := os.ReadFile("../events/verify.sql")
	check(t, err)
	expect(t, s.invAdmin, string(invVerify))
	mutTx, err := s.invAdmin.Begin(ctx)
	check(t, err)
	defer func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		_ = postgres.Rollback(cleanCtx, mutTx)
	}()
	_, err = mutTx.Exec(ctx, "CREATE TABLE app.mail_deliveries (delivery_id uuid)")
	check(t, err)
	var invVerifyWithMail bool
	check(t, mutTx.QueryRow(ctx, string(invVerify)).Scan(&invVerifyWithMail))
	check(t, mutTx.Rollback(ctx))
	if invVerifyWithMail {
		t.Fatal("events/verify.sql passed while app.mail_deliveries existed")
	}
	mailVerify, err := os.ReadFile("../events/mail/verify.sql")
	check(t, err)
	expect(t, s.mailAdmin, string(mailVerify))

	crossCfg := s.cluster.Config("mail_worker")
	crossCfg.Database = "invitations"
	crossCtx, crossCancel := context.WithTimeout(ctx, 5*time.Second)
	defer crossCancel()
	if badPool, err := postgres.NewWorkerPool(crossCtx, "invitations", crossCfg); err == nil {
		badPool.Close()
		t.Fatal("mail_worker connected to invitations database")
	}

	intruderConn, err := rpcclient.ConnectWorkerTLS("invitations", 64<<10,
		rpcclient.Target{Target: s.rpcAddr, TimeoutMillis: 1000},
		peer.TLS{
			CAFile:   filepath.Join(s.certDir, "ca.pem"),
			CertFile: filepath.Join(s.certDir, "intruder.test.pem"),
			KeyFile:  filepath.Join(s.certDir, "intruder.test.key"),
		},
		"invitations-mail.test",
	)
	check(t, err)
	defer intruderConn.Close()
	if _, err := invmailv1.NewInvitationsMailServiceClient(intruderConn).GetInvitationMailData(ctx, &invmailv1.GetInvitationMailDataRequest{
		InvitationId: new(uuid.New().String()),
	}); err == nil {
		t.Fatal("disallowed mTLS peer accessed GetInvitationMailData")
	}
	authCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer forbidden"))
	if _, err := s.sourceClient.GetInvitationMailData(authCtx, &invmailv1.GetInvitationMailDataRequest{
		InvitationId: new(uuid.New().String()),
	}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("bearer metadata on ServiceOnly RPC got %v, want Unauthenticated", err)
	}
	if _, err := s.sourceClient.GetInvitationMailData(ctx, &invmailv1.GetInvitationMailDataRequest{
		InvitationId: new("not-a-uuid"),
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid UUID over mTLS got %v, want InvalidArgument", err)
	}

	mailSubClient := connect(t, s.brokerSrv, broker.MailSubscriber)
	denyCtx, cancelDeny := context.WithTimeout(ctx, time.Second)
	_, err = mailSubClient.Bind(denyCtx, jetstream.ConsumerSpec{Stream: contract.Stream, Durable: "AUDIT_INVITATION_CREATED", Subject: contract.Created.Subject, HandlerBudget: inbox.HandlerBudget})
	cancelDeny()
	if err == nil {
		t.Fatal("mail_sub bound AUDIT_INVITATION_CREATED")
	}

	_, err = s.mailAdmin.Exec(ctx, "REVOKE SELECT ON app.mail_deliveries FROM mail_worker")
	check(t, err)
	defer func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		_, _ = s.mailAdmin.Exec(cleanCtx, "GRANT SELECT ON app.mail_deliveries TO mail_worker")
	}()
	if err := s.mailRunner.Run(ctx, s.mailRunnerConfig()); !errors.Is(err, mailsub.ErrAccess) {
		t.Fatalf("subscriber without SELECT on mail_deliveries returned %v, want ErrAccess", err)
	}
	if err := mailwkr.Run(ctx, s.mailWorkerPool, s.resendClient, s.sourceClient, 1, 1500*time.Millisecond, 2*time.Second); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("mail worker without SELECT on mail_deliveries returned %v, want jobs.ErrAccess", err)
	}
	_, err = s.mailAdmin.Exec(ctx, "GRANT SELECT ON app.mail_deliveries TO mail_worker")
	check(t, err)
}

func (s *eventMailSuite) testHappyPathMatchAndUnlockedPrepare(t *testing.T) {
	ctx := t.Context()
	const happyEmail = "happy@example.test"
	happyKey := uuid.New().String()
	happyID := s.postInvitation(t, happyKey, happyEmail)
	if replayed := s.postInvitation(t, happyKey, happyEmail); replayed != happyID {
		t.Fatalf("replay returned %q, want %q", replayed, happyID)
	}
	expect(t, s.invAdmin, `SELECT count(*)=1 AND bool_and(args::text NOT LIKE '%'||$1||'%')
		FROM app.river_job WHERE queue='publish' AND args#>>'{immutable_attributes,ce-subject,0}'=$2`, happyEmail, happyID)
	happyEventID := s.eventIDFor(t, happyID)

	s.runRelayUntil(t, `SELECT state='completed' AND metadata->'publication'->>'stream'='INVITATIONS'
		AND (metadata->'publication'->>'sequence')::bigint > 0 FROM app.river_job WHERE args->>'event_id'=$1`, happyEventID)
	var happySeq uint64
	check(t, s.invAdmin.QueryRow(ctx, `SELECT (metadata->'publication'->>'sequence')::bigint
		FROM app.river_job WHERE args->>'event_id'=$1`, happyEventID).Scan(&happySeq))
	stream, err := s.recovery.JS.Stream(ctx, contract.Stream)
	check(t, err)
	rawHappy, err := stream.GetMsg(ctx, happySeq)
	check(t, err)
	wantHappyData := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), happyID)
	if bytes.Contains(rawHappy.Data, []byte(happyEmail)) || !bytes.Equal(rawHappy.Data, wantHappyData) {
		t.Fatal("stream payload leaked PII or differed from invitation ID")
	}

	happyMeta, err := contract.Created.Parse(event.Message{Subject: rawHappy.Subject, Header: rawHappy.Header, Data: rawHappy.Data})
	check(t, err)
	happyOccurredAt, err := happyMeta.OccurredAt()
	check(t, err)
	s.runSubscriberUntil(t, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
		AND (SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$2 AND status='pending'
			AND delivery_key='invitation:'||$2::text AND send_by = $3::timestamptz + interval '24 hours')
		AND (SELECT count(*)=1 FROM app.river_job WHERE queue='mail' AND state='available'
			AND args @> jsonb_build_object('delivery_id', (SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$2)))`,
		happyEventID, happyID, happyOccurredAt)

	happyDelivery := inbox.Delivery{
		LogicalConsumer: "mail.invitation_created", Stream: contract.Stream, Generation: s.generation, Sequence: happySeq,
		Message: event.Message{Subject: rawHappy.Subject, Header: rawHappy.Header, Data: rawHappy.Data},
	}
	check(t, pgx.BeginFunc(ctx, s.mailWorkerPool, func(tx pgx.Tx) error {
		ok, err := mailsub.Match(ctx, tx, happyDelivery)
		if err != nil || !ok {
			t.Fatalf("mailsub.Match pending = (%v, %v), want (true, nil)", ok, err)
		}
		return nil
	}))

	unappliedEvt := uuid.NewV7()
	unappliedInv := uuid.New().String()
	unappliedMsg, err := contract.EncodeCreated(unappliedEvt.String(), unappliedInv, time.Now())
	check(t, err)
	check(t, pgx.BeginFunc(ctx, s.mailWorkerPool, func(tx pgx.Tx) error {
		ok, err := mailsub.Match(ctx, tx, inbox.Delivery{
			LogicalConsumer: "mail.invitation_created", Stream: contract.Stream, Generation: s.generation, Sequence: 99,
			Message: unappliedMsg,
		})
		if err != nil || ok {
			t.Fatalf("mailsub.Match unapplied = (%v, %v), want (false, nil)", ok, err)
		}
		if _, err := mailsub.Match(ctx, tx, inbox.Delivery{
			LogicalConsumer: "mail.invitation_created", Stream: contract.Stream, Generation: s.generation, Sequence: 99,
			Message: event.Message{Subject: contract.Created.Subject, Data: []byte{0xff}},
		}); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("mailsub.Match invalid = %v, want event.ErrInvalid", err)
		}
		mismatchHdr := nats.Header(http.Header(rawHappy.Header).Clone())
		mismatchHdr["ce-subject"] = []string{unappliedInv}
		if _, err := mailsub.Match(ctx, tx, inbox.Delivery{
			LogicalConsumer: "mail.invitation_created", Stream: contract.Stream, Generation: s.generation, Sequence: happySeq,
			Message: event.Message{Subject: rawHappy.Subject, Header: mismatchHdr, Data: unappliedMsg.Data},
		}); !errors.Is(err, inbox.ErrConflict) {
			t.Fatalf("mailsub.Match inbox conflict = %v, want inbox.ErrConflict", err)
		}
		return nil
	}))
	for _, tc := range []struct {
		name string
		sql  string
		want error
	}{
		{"missing_delivery", "DELETE FROM app.mail_deliveries WHERE source_id=$1", inbox.ErrConflict},
		{"spec_mismatch", "UPDATE app.mail_deliveries SET source_kind='other' WHERE source_id=$1", inbox.ErrConflict},
		{"pending_missing_job", "DELETE FROM app.river_job WHERE queue='mail' AND args->>'delivery_id'=(SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1)", inbox.ErrUncertain},
	} {
		tx, err := s.mailAdmin.Begin(ctx)
		check(t, err)
		_, err = tx.Exec(ctx, tc.sql, happyID)
		check(t, err)
		ok, matchErr := mailsub.Match(ctx, tx, happyDelivery)
		check(t, tx.Rollback(ctx))
		if ok || !errors.Is(matchErr, tc.want) {
			t.Fatalf("mailsub.Match %s = (%v, %v), want (false, %v)", tc.name, ok, matchErr, tc.want)
		}
	}

	happyDelID := s.deliveryIDFor(t, happyID)
	var prepareSawUnlocked atomic.Bool
	reg := jobs.NewRegistry()
	jobs.Register(reg, mailenqueue.Queue, 1, &mailworker.Worker{
		Pool:      s.mailWorkerPool,
		Transport: s.resendClient,
		Prepare: func(pctx context.Context, d mailworker.Delivery) (mailworker.Prepared, error) {
			lockTx, err := s.mailWorkerPool.Begin(pctx)
			if err != nil {
				return mailworker.Prepared{}, err
			}
			var locked int
			lockErr := lockTx.QueryRow(pctx, "SELECT 1 FROM app.mail_deliveries WHERE delivery_id=$1 FOR UPDATE NOWAIT", d.ID).Scan(&locked)
			_ = lockTx.Rollback(pctx)
			if lockErr != nil {
				return mailworker.Prepared{}, lockErr
			}
			prepareSawUnlocked.Store(true)
			reply, err := s.sourceClient.GetInvitationMailData(pctx, &invmailv1.GetInvitationMailDataRequest{InvitationId: new(d.SourceID)})
			if err != nil {
				return mailworker.Prepared{}, err
			}
			return mailworker.Ready(reply.GetRecipientEmail(), mailtemplate.Rendered{
				Subject: "Invitation",
				Text:    "Invitation ID: " + d.SourceID,
				HTML:    "<p>" + d.SourceID + "</p>",
			}), nil
		},
		PrepareTimeout: 1500 * time.Millisecond,
		SendTimeout:    2 * time.Second,
	})
	outsideDone, outsideErrFn, stopOutside := startBackground(t, ctx, func(runCtx context.Context) error {
		return jobs.Run(runCtx, s.mailWorkerPool, reg)
	})
	awaitSQLOrDone(t, ctx, s.mailAdmin, outsideDone, outsideErrFn, 15*time.Second, 25*time.Millisecond, `SELECT d.status='accepted' AND d.provider_name='resend' AND d.provider_message_id IS NOT NULL
		AND d.attempt_count=1 AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, happyDelID)
	check(t, stopOutside())
	if !prepareSawUnlocked.Load() {
		t.Fatal("Prepare did not confirm app.mail_deliveries row was unlocked during Prepare")
	}
	sentHappy, ok := s.mailSrv.ByKey(happyDelID)
	if !ok || len(sentHappy.To) != 1 || sentHappy.To[0] != happyEmail || !strings.Contains(sentHappy.Text, happyID) {
		t.Fatalf("unexpected happy email: ok=%v msg=%+v", ok, sentHappy)
	}
	check(t, pgx.BeginFunc(ctx, s.mailWorkerPool, func(tx pgx.Tx) error {
		ok, err := mailsub.Match(ctx, tx, happyDelivery)
		if err != nil || !ok {
			t.Fatalf("mailsub.Match accepted = (%v, %v), want (true, nil)", ok, err)
		}
		return nil
	}))
}

func (s *eventMailSuite) testSpecConflictQuarantine(t *testing.T) {
	ctx := t.Context()
	specConflictInvID := uuid.New().String()
	_, err := s.mailAdmin.Exec(ctx, `INSERT INTO app.mail_deliveries
		(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
		VALUES ($1, $2, 'other_kind', $3, 'invitation', 1, now() + interval '1 hour')`,
		uuid.NewV7(), "invitation:"+specConflictInvID, specConflictInvID)
	check(t, err)
	specConflictEvt := uuid.NewV7()
	specConflictMsg, err := contract.EncodeCreated(specConflictEvt.String(), specConflictInvID, time.Now())
	check(t, err)
	specAck, err := s.publisher.Publish(ctx, contract.Stream, &nats.Msg{
		Subject: specConflictMsg.Subject, Header: specConflictMsg.Header, Data: specConflictMsg.Data,
	})
	check(t, err)
	s.runSubscriberUntil(t, `SELECT count(*)=1 FROM app.inbox_quarantine
		WHERE event_id=$1 AND failure_code='conflict' AND stream_sequence=$2`, specConflictEvt.String(), specAck.Sequence)
	expect(t, s.mailAdmin, `SELECT NOT EXISTS(SELECT FROM app.inbox WHERE event_id=$1)`, specConflictEvt.String())
}

func (s *eventMailSuite) testSourceOutageAndRecoveryCLI(t *testing.T) {
	ctx := t.Context()
	const rpcDownEmail = "rpc-down@example.test"
	rpcDownID := s.postInvitation(t, uuid.New().String(), rpcDownEmail)
	rpcDownEventID := s.eventIDFor(t, rpcDownID)
	s.runRelayUntil(t, `SELECT state='completed' FROM app.river_job WHERE args->>'event_id'=$1`, rpcDownEventID)

	dir := t.TempDir()
	outageAddr := freeAddress(t)
	outageCfgPath := writeJSONFile(t, dir, "outage-mail-source.yaml", mailserver.Config{
		Postgres: s.cluster.Config("invitations_app"),
		RPC: mailserver.ServerConfig{
			Server: local.Server{ListenOn: outageAddr, TimeoutMillis: 2000, MaxBytes: 64 << 10, MaxConcurrent: 8, ShutdownWaitMillis: 5000},
			TLS: peer.TLS{
				CAFile:   filepath.Join(s.certDir, "ca.pem"),
				CertFile: filepath.Join(s.certDir, "server.pem"),
				KeyFile:  filepath.Join(s.certDir, "server.key"),
			},
			AllowedPeers: []string{"mail-worker.test"},
		},
	})
	outageConn, err := rpcclient.ConnectWorkerTLS("invitations", 64<<10,
		rpcclient.Target{Target: outageAddr, TimeoutMillis: 1500},
		peer.TLS{
			CAFile:   filepath.Join(s.certDir, "ca.pem"),
			CertFile: filepath.Join(s.certDir, "mail-worker.test.pem"),
			KeyFile:  filepath.Join(s.certDir, "mail-worker.test.key"),
		},
		"invitations-mail.test",
	)
	check(t, err)
	defer outageConn.Close()
	outageClient := invmailv1.NewInvitationsMailServiceClient(outageConn)

	runOutageWorkerUntil := func(cond string, args ...any) {
		t.Helper()
		done, errFn, stopRun := startBackground(t, ctx, func(runCtx context.Context) error {
			return mailwkr.Run(runCtx, s.mailWorkerPool, s.resendClient, outageClient, 2, 1500*time.Millisecond, 2*time.Second)
		})
		awaitSQLOrDone(t, ctx, s.mailAdmin, done, errFn, 15*time.Second, 25*time.Millisecond, cond, args...)
		check(t, stopRun())
	}

	s.runSubscriberUntil(t, `SELECT EXISTS(SELECT FROM app.inbox WHERE event_id=$1)
		AND EXISTS(SELECT FROM app.mail_deliveries WHERE source_id=$2 AND status='pending')`, rpcDownEventID, rpcDownID)
	rpcDownDelID := s.deliveryIDFor(t, rpcDownID)
	callsBeforeRPCDown := s.mailSrv.Calls()
	runOutageWorkerUntil(`SELECT d.status='retryable' AND d.uncertain_since IS NULL
		AND d.last_error_code='mail_source_unavailable' AND d.attempt_count=0
		AND j.state='retryable'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, rpcDownDelID)
	if s.mailSrv.Calls() != callsBeforeRPCDown {
		t.Fatalf("unavailable owner RPC still contacted mail provider (%d calls)", s.mailSrv.Calls()-callsBeforeRPCDown)
	}

	recoverBin := buildBinary(t, dir, "mail-recover", "../events/mail/cmd/mail-recover")
	current, err := mailrecover.Inspect(ctx, s.mailWorkerPool, rpcDownDelID, mailrecover.Handler{})
	check(t, err)
	if current.Status != "retryable" || current.JobState != "retryable" || current.JobAttempt < 1 || current.AttemptCount != 0 {
		t.Fatal("expected a retryable source failure without a send attempt")
	}
	approval := mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: rpcDownDelID, Action: mailrecover.ActionRetry,
		Actor: "operator", Reason: "source restored", Budget: 1,
		ExpectedStatus: current.Status, ExpectedJobState: current.JobState, ExpectedJobAttempt: current.JobAttempt,
	}
	approvalFile := writeJSONFile(t, dir, "decision.json", approval)
	recoveryFile := writeJSONFile(t, dir, "mail-recovery.json", map[string]any{
		"Postgres": s.cluster.Config("mail_worker"), "ApprovalFile": approvalFile, "Operator": approval.Actor,
		"Source": map[string]any{"Target": outageAddr, "ServerName": "invitations-mail.test", "TimeoutMillis": 1500},
		"WorkloadTLS": peer.TLS{
			CAFile:   filepath.Join(s.certDir, "ca.pem"),
			CertFile: filepath.Join(s.certDir, "mail-worker.test.pem"), KeyFile: filepath.Join(s.certDir, "mail-worker.test.key"),
		},
	})
	retry := func() ([]byte, error) {
		return exec.CommandContext(ctx, recoverBin, "-f", recoveryFile).Output()
	}
	if _, err := retry(); err == nil {
		t.Fatal("retry approved without the invitation owner")
	}
	expect(t, s.mailAdmin, "SELECT count(*)=0 FROM app.mail_delivery_recovery WHERE decision_id=$1", approval.ID)

	outageProc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 6 * time.Second}, s.sourceBin, "-f", outageCfgPath)
	awaitCondOrDone(t, ctx, "mail RPC recovered", outageProc.Done(), outageProc.Wait, func() bool {
		return rpcclient.Ready(ctx, outageConn)
	})
	for _, repeated := range []bool{false, true} {
		out, err := retry()
		if failure, ok := errors.AsType[*exec.ExitError](err); ok {
			t.Fatalf("recovery failed (replay=%t): %s", repeated, failure.Stderr)
		}
		check(t, err)
		var report mailrecover.Report
		check(t, json.Unmarshal(out, &report))
		if report.DeliveryID != rpcDownDelID || report.AlreadyApplied != repeated || bytes.Contains(out, []byte(rpcDownEmail)) {
			t.Fatal("incorrect mail recovery outcome")
		}
	}
	expect(t, s.mailAdmin, "SELECT count(*)=1 FROM app.mail_delivery_recovery WHERE decision_id=$1", approval.ID)
	runOutageWorkerUntil(`SELECT status='accepted' AND attempt_count=1 FROM app.mail_deliveries WHERE delivery_id=$1`, rpcDownDelID)
	if sent, ok := s.mailSrv.ByKey(rpcDownDelID); !ok || sent.To[0] != rpcDownEmail {
		t.Fatalf("rpc-down recovery email missing: ok=%v msg=%+v", ok, sent)
	}
}

func (s *eventMailSuite) testRevokedAndMissingInvitations(t *testing.T) {
	ctx := t.Context()
	const revokedPreEmail = "revoked-pre@example.test"
	revokedPreID := s.postInvitation(t, uuid.New().String(), revokedPreEmail)
	revokedPreEventID := s.eventIDFor(t, revokedPreID)
	s.runRelayUntil(t, `SELECT state='completed' FROM app.river_job WHERE args->>'event_id'=$1`, revokedPreEventID)
	s.runSubscriberUntil(t, `SELECT EXISTS(SELECT FROM app.mail_deliveries WHERE source_id=$1 AND status='pending')`, revokedPreID)
	revokedPreDelID := s.deliveryIDFor(t, revokedPreID)
	_, err := s.invAdmin.Exec(ctx, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", revokedPreID)
	check(t, err)
	revokedReply, err := s.sourceClient.GetInvitationMailData(ctx, &invmailv1.GetInvitationMailDataRequest{
		InvitationId: new(revokedPreID),
	})
	check(t, err)
	if revokedReply.GetStatus() != invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_REVOKED || revokedReply.RecipientEmail != nil {
		t.Fatalf("revoked RPC reply leaked email or wrong status: %+v", revokedReply)
	}
	callsBeforeRevokedPre := s.mailSrv.Calls()
	s.runMailWorkerUntil(t, `SELECT d.status='cancelled' AND d.cancel_reason='revoked'
		AND d.uncertain_since IS NULL AND d.attempt_count=0 AND d.finalized_at IS NOT NULL
		AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, revokedPreDelID)
	if s.mailSrv.Calls() != callsBeforeRevokedPre {
		t.Fatalf("revoked invitation contacted mail provider (%d calls)", s.mailSrv.Calls()-callsBeforeRevokedPre)
	}

	missingEvtID := uuid.NewV7()
	missingInvID := uuid.New().String()
	missingMsg, err := contract.EncodeCreated(missingEvtID.String(), missingInvID, time.Now())
	check(t, err)
	_, err = s.publisher.Publish(ctx, contract.Stream, &nats.Msg{
		Subject: missingMsg.Subject, Header: missingMsg.Header, Data: missingMsg.Data,
	})
	check(t, err)
	s.runSubscriberUntil(t, `SELECT EXISTS(SELECT FROM app.mail_deliveries WHERE source_id=$1 AND status='pending')`, missingInvID)
	missingDelID := s.deliveryIDFor(t, missingInvID)
	callsBeforeMissing := s.mailSrv.Calls()
	s.runMailWorkerUntil(t, `SELECT d.status='cancelled' AND d.cancel_reason='not_found'
		AND d.uncertain_since IS NULL AND d.attempt_count=0 AND d.finalized_at IS NOT NULL
		AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, missingDelID)
	if s.mailSrv.Calls() != callsBeforeMissing {
		t.Fatalf("missing invitation contacted mail provider (%d calls)", s.mailSrv.Calls()-callsBeforeMissing)
	}

	const revokedPostEmail = "revoked-post@example.test"
	revokedPostID := s.postInvitation(t, uuid.New().String(), revokedPostEmail)
	revokedPostEventID := s.eventIDFor(t, revokedPostID)
	s.runRelayUntil(t, `SELECT state='completed' FROM app.river_job WHERE args->>'event_id'=$1`, revokedPostEventID)
	s.runSubscriberUntil(t, `SELECT EXISTS(SELECT FROM app.mail_deliveries WHERE source_id=$1 AND status='pending')`, revokedPostID)
	revokedPostDelID := s.deliveryIDFor(t, revokedPostID)
	s.mailSrv.QueueFor(revokedPostDelID, mailtest.Action{DropAfterAccept: true})
	s.runMailWorkerUntil(t, `SELECT status='uncertain' AND uncertain_since IS NOT NULL AND attempt_count=1
		FROM app.mail_deliveries WHERE delivery_id=$1`, revokedPostDelID)
	_, err = s.invAdmin.Exec(ctx, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", revokedPostID)
	check(t, err)
	_, err = s.mailAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1`, revokedPostDelID)
	check(t, err)
	callsBeforeRevokedPost := s.mailSrv.Calls()
	s.runMailWorkerUntil(t, `SELECT d.status='needs_reconciliation' AND d.last_error_code='mail_revoked_after_uncertain'
		AND d.attempt_count=1 AND j.state='cancelled'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, revokedPostDelID)
	if s.mailSrv.Calls() != callsBeforeRevokedPost {
		t.Fatalf("revoked-after-uncertain made %d extra provider calls, want 0", s.mailSrv.Calls()-callsBeforeRevokedPost)
	}
}

func (s *eventMailSuite) testSubscriberAndWorkerBinaries(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	subBin := buildBinary(t, dir, "mail-subscriber", "../events/mail/cmd/subscriber")
	subCfgPath := writeJSONFile(t, dir, "mail-subscriber.yaml", map[string]any{
		"Postgres":        s.cluster.Config("mail_worker"),
		"JetStream":       s.brokerSrv.Config(broker.MailSubscriber),
		"LogicalConsumer": mailsub.LogicalConsumer,
		"Durable":         mailsub.DefaultDurable,
		"Generation":      s.generation,
	})

	const cmdSubEmail = "cmd-sub@example.test"
	cmdSubID := s.postInvitation(t, uuid.New().String(), cmdSubEmail)
	cmdSubEventID := s.eventIDFor(t, cmdSubID)
	s.runRelayUntil(t, `SELECT state='completed' FROM app.river_job WHERE args->>'event_id'=$1`, cmdSubEventID)

	provisioner := connect(t, s.brokerSrv, broker.Provisioner)
	mailSubObs, err := provisioner.JS.Consumer(ctx, contract.Stream, mailsub.DefaultDurable)
	check(t, err)
	infoBeforeCmd, err := mailSubObs.Info(ctx)
	check(t, err)
	if infoBeforeCmd.NumPending != 1 {
		t.Fatalf("expected 1 pending delivery for mail-subscriber binary, got %+v", infoBeforeCmd)
	}

	subProc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 6 * time.Second}, subBin, "-f", subCfgPath)
	awaitSQLOrDone(t, ctx, s.mailAdmin, subProc.Done(), subProc.Wait, 15*time.Second, 25*time.Millisecond, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
		AND (SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$2 AND status='pending')`, cmdSubEventID, cmdSubID)
	awaitCondOrDone(t, ctx, "mail-subscriber binary acknowledged delivery", subProc.Done(), subProc.Wait, func() bool {
		cur, err := mailSubObs.Info(ctx)
		return err == nil && cur.Delivered.Consumer == infoBeforeCmd.Delivered.Consumer+1 && cur.NumPending == 0 && cur.NumAckPending == 0
	})
	subLogs := s.stopProc(t, subProc)
	readyIdx := strings.Index(subLogs, "mail_subscriber_ready")
	stopIdx := strings.Index(subLogs, "mail_subscriber_stopping")
	drainIdx := strings.Index(subLogs, "mail_subscriber_drained")
	if readyIdx < 0 || stopIdx <= readyIdx || drainIdx <= stopIdx {
		t.Fatalf("mail-subscriber binary lifecycle order mismatch:\n%s", subLogs)
	}

	cmdSubDelID := s.deliveryIDFor(t, cmdSubID)
	workerBin := buildBinary(t, dir, "mail-worker", "../events/mail/cmd/worker")
	workerCfgPath := writeJSONFile(t, dir, "mail-worker.yaml", map[string]any{
		"Postgres": s.cluster.Config("mail_worker"),
		"Source": map[string]any{
			"Target":        s.rpcAddr,
			"ServerName":    "invitations-mail.test",
			"TimeoutMillis": 1500,
		},
		"WorkloadTLS": peer.TLS{
			CAFile:   filepath.Join(s.certDir, "ca.pem"),
			CertFile: filepath.Join(s.certDir, "mail-worker.test.pem"),
			KeyFile:  filepath.Join(s.certDir, "mail-worker.test.key"),
		},
		"Mail": s.mailSrv.Config("Invitations <no-reply@example.test>"),
	})
	workerProc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 6 * time.Second}, workerBin, "-f", workerCfgPath)
	awaitSQLOrDone(t, ctx, s.mailAdmin, workerProc.Done(), workerProc.Wait, 15*time.Second, 25*time.Millisecond, `SELECT d.status='accepted' AND d.provider_name='resend' AND d.provider_message_id IS NOT NULL
		AND d.attempt_count=1 AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, cmdSubDelID)
	workerLogs := s.stopProc(t, workerProc)
	if strings.Contains(workerLogs, cmdSubEmail) {
		t.Fatalf("mail-worker binary logs leaked recipient email:\n%s", workerLogs)
	}
	expect(t, s.mailAdmin, `SELECT NOT EXISTS (SELECT FROM app.river_leader)`)
	if sent, ok := s.mailSrv.ByKey(cmdSubDelID); !ok || len(sent.To) != 1 || sent.To[0] != cmdSubEmail {
		t.Fatalf("mail-worker binary email missing: ok=%v msg=%+v", ok, sent)
	}
}
