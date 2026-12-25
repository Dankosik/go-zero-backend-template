//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/invitations/events/contract"
	mailsub "example.com/backend/examples/invitations/events/mail/subscriber"
	mailwkr "example.com/backend/examples/invitations/events/mail/worker"
	"example.com/backend/examples/invitations/events/producer"
	relayworker "example.com/backend/examples/invitations/events/worker"
	"example.com/backend/examples/invitations/internal/svc"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/examples/invitations/rpc/mailserver"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/resend"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/mtls"
	identitytest "example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestInvitationEventMailDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()

	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../events")
	cluster.Prepare(t, "mail", "worker")
	_, err := migrate.Run(ctx, migrate.Options{
		Owner: "mail", Roles: []string{"worker"}, River: jobsmigrate.River{},
		Dir: "../events/mail/migrations", VerifyFile: "../events/mail/verify.sql",
		Config: cluster.Config("mail_migrator"),
	})
	check(t, err)

	invAdmin, err := pgx.Connect(ctx, cluster.AdminDSN("invitations"))
	check(t, err)
	defer invAdmin.Close(t.Context())
	mailAdmin, err := pgx.Connect(ctx, cluster.AdminDSN("mail"))
	check(t, err)
	defer mailAdmin.Close(t.Context())

	invVerify, err := os.ReadFile("../events/verify.sql")
	check(t, err)
	expect(t, invAdmin, string(invVerify))
	mutTx, err := invAdmin.Begin(ctx)
	check(t, err)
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
	expect(t, mailAdmin, string(mailVerify))

	crossCfg := cluster.Config("mail_worker")
	crossCfg.Database = "invitations"
	if badPool, err := postgres.NewWorkerPool(ctx, "invitations", crossCfg); err == nil {
		badPool.Close()
		t.Fatal("mail_worker connected to invitations database")
	}

	invAppPool, err := postgres.NewPool(ctx, "invitations", cluster.Config("invitations_app"))
	check(t, err)
	defer invAppPool.Close()
	invWorkerPool, err := postgres.NewWorkerPool(ctx, "invitations", cluster.Config("invitations_worker"))
	check(t, err)
	defer invWorkerPool.Close()
	mailWorkerPool, err := postgres.NewWorkerPool(ctx, "mail", cluster.Config("mail_worker"))
	check(t, err)
	defer mailWorkerPool.Close()

	issuer := identitytest.New(t, "team-web", "team-api", "invitations.get invitations.create")
	teamID := uuid.New().String()
	accountID := uuid.New().String()
	_, err = invAdmin.Exec(ctx, "INSERT INTO app.invitation_accounts VALUES ($1,'admin',$2)", issuer.Issuer, accountID)
	check(t, err)
	_, err = invAdmin.Exec(ctx, `INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations)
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
	check(t, invSvc.CheckStartup(ctx))
	serviceCtx, err := newServiceContext(4096, trust, identity.Profile{ClientID: "team-web", Audience: "team-api"}, teamID, invSvc)
	check(t, err)
	apiServer := mountInvitations(t, serviceCtx, invSvc.Ready, new(atomic.Int32))
	adminToken := issuer.Access(t, "admin", "s1", "team-api")

	postInvitation := func(idemKey, recipient string) string {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiServer.URL+"/v1/invitations",
			strings.NewReader(`{"email":`+jsonString(t, recipient)+`}`))
		check(t, err)
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", `"`+idemKey+`"`)
		resp, err := apiServer.Client().Do(req)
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

	certDir := t.TempDir()
	check(t, mtls.WriteServer(certDir, "invitations-mail.test", time.Now(), "mail-worker.test", "intruder.test"))
	rpcAddr := freeAddress(t)
	sourceBin := filepath.Join(certDir, "mail-source")
	build := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-o", sourceBin, "../events/cmd/mail-source")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build mail source: %v\n%s", err, out)
	}
	cfg := mailserver.Config{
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
	}
	raw, err := json.Marshal(cfg)
	check(t, err)
	configPath := filepath.Join(certDir, "mail-source.yaml")
	check(t, os.WriteFile(configPath, raw, 0o600))
	startMailRPC := func() *childProc {
		t.Helper()
		p := &childProc{cmd: exec.Command(sourceBin, "-f", configPath)}
		p.cmd.Stdout, p.cmd.Stderr = &p.logs, &p.logs
		check(t, p.cmd.Start())
		return p
	}
	rpcServer := startMailRPC()
	t.Cleanup(func() {
		if rpcServer != nil {
			rpcServer.stop(t)
		}
	})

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
	defer workerConn.Close()
	readyCtx, finishStartup := context.WithTimeout(ctx, 10*time.Second)
	defer finishStartup()
	awaitCond(t, readyCtx, "mail RPC ready", func() bool { return rpcclient.Ready(readyCtx, workerConn) })
	finishStartup()

	intruderConn, err := rpcclient.ConnectWorkerTLS("invitations", 64<<10,
		rpcclient.Target{Target: rpcAddr, TimeoutMillis: 1000},
		peer.TLS{
			CAFile:   filepath.Join(certDir, "ca.pem"),
			CertFile: filepath.Join(certDir, "intruder.test.pem"),
			KeyFile:  filepath.Join(certDir, "intruder.test.key"),
		},
		"invitations-mail.test",
	)
	check(t, err)
	defer intruderConn.Close()
	sourceClient := invmailv1.NewInvitationsMailServiceClient(workerConn)
	if _, err := invmailv1.NewInvitationsMailServiceClient(intruderConn).GetInvitationMailData(ctx, &invmailv1.GetInvitationMailDataRequest{
		InvitationId: new(uuid.New().String()),
	}); err == nil {
		t.Fatal("disallowed mTLS peer accessed GetInvitationMailData")
	}
	authCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer forbidden"))
	if _, err := sourceClient.GetInvitationMailData(authCtx, &invmailv1.GetInvitationMailDataRequest{
		InvitationId: new(uuid.New().String()),
	}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("bearer metadata on ServiceOnly RPC got %v, want Unauthenticated", err)
	}
	if _, err := sourceClient.GetInvitationMailData(ctx, &invmailv1.GetInvitationMailDataRequest{
		InvitationId: new("not-a-uuid"),
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid UUID over mTLS got %v, want InvalidArgument", err)
	}

	brokerSrv := broker.StartInvitations(t)
	publisher := connect(t, brokerSrv, broker.Publisher)
	recovery := connect(t, brokerSrv, broker.Recovery)
	mailSubClient := connect(t, brokerSrv, broker.MailSubscriber)
	denyCtx, cancelDeny := context.WithTimeout(ctx, time.Second)
	_, err = mailSubClient.Bind(denyCtx, jetstream.ConsumerSpec{Stream: contract.Stream, Durable: "AUDIT_INVITATION_CREATED", Subject: contract.Created.Subject, HandlerBudget: inbox.HandlerBudget})
	cancelDeny()
	if err == nil {
		t.Fatal("mail_sub bound AUDIT_INVITATION_CREATED")
	}

	mailSrv := mailtest.Start(t)
	resendClient, err := resend.New(mailSrv.Config("Invitations <no-reply@example.test>"))
	check(t, err)

	mailRunner := runner.Subscriber{
		Owner:       "mail",
		ServiceName: "mail-subscriber",
		Stream:      contract.Stream,
		Subject:     contract.Created.Subject,
		CheckAccess: mailsub.CheckAccess,
		Apply:       func(string) (inbox.Apply, error) { return mailsub.NewApply() },
	}
	generation := uuid.New().String()
	mailRunnerConfig := func() runner.Config {
		return runner.Config{
			Postgres:        cluster.Config("mail_worker"),
			JetStream:       brokerSrv.Config(broker.MailSubscriber),
			LogicalConsumer: mailsub.LogicalConsumer,
			Durable:         mailsub.DefaultDurable,
			Generation:      generation,
		}
	}

	_, err = mailAdmin.Exec(ctx, "REVOKE SELECT ON app.mail_deliveries FROM mail_worker")
	check(t, err)
	if err := mailRunner.Run(ctx, mailRunnerConfig()); !errors.Is(err, mailsub.ErrAccess) {
		t.Fatalf("subscriber without SELECT on mail_deliveries returned %v, want ErrAccess", err)
	}
	if err := mailwkr.Run(ctx, mailWorkerPool, resendClient, sourceClient, 1, 1500*time.Millisecond, 2*time.Second); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("mail worker without SELECT on mail_deliveries returned %v, want jobs.ErrAccess", err)
	}
	_, err = mailAdmin.Exec(ctx, "GRANT SELECT ON app.mail_deliveries TO mail_worker")
	check(t, err)

	runRelayUntil := func(cond string, args ...any) {
		t.Helper()
		run, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- relayworker.Run(run, invWorkerPool, publisher.Publish) }()
		defer func() { stop(); check(t, <-done) }()
		awaitSQL(t, ctx, invAdmin, cond, args...)
	}
	runSubscriberUntil := func(cond string, args ...any) {
		t.Helper()
		run, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- mailRunner.Run(run, mailRunnerConfig()) }()
		defer func() { stop(); check(t, <-done) }()
		awaitSQL(t, ctx, mailAdmin, cond, args...)
	}
	runMailWorkerUntil := func(cond string, args ...any) {
		t.Helper()
		run, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			done <- mailwkr.Run(run, mailWorkerPool, resendClient, sourceClient, 2, 1500*time.Millisecond, 2*time.Second)
		}()
		defer func() { stop(); check(t, <-done) }()
		awaitSQL(t, ctx, mailAdmin, cond, args...)
	}
	deliveryIDFor := func(invID string) string {
		t.Helper()
		var d string
		check(t, mailAdmin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", invID).Scan(&d))
		return d
	}

	const happyEmail = "happy@example.test"
	happyKey := uuid.New().String()
	happyID := postInvitation(happyKey, happyEmail)
	if replayed := postInvitation(happyKey, happyEmail); replayed != happyID {
		t.Fatalf("replay returned %q, want %q", replayed, happyID)
	}
	expect(t, invAdmin, `SELECT count(*)=1 AND bool_and(args::text NOT LIKE '%'||$1||'%')
		FROM app.river_job WHERE queue='publish'`, happyEmail)
	var happyEventID string
	check(t, invAdmin.QueryRow(ctx, `SELECT event_id::text FROM app.outbox_publication`).Scan(&happyEventID))

	runRelayUntil(`SELECT state='completed' AND metadata->'publication'->>'stream'='INVITATIONS'
		AND (metadata->'publication'->>'sequence')::bigint=1 FROM app.river_job WHERE args->>'event_id'=$1`, happyEventID)
	stream, err := recovery.JS.Stream(ctx, contract.Stream)
	check(t, err)
	rawHappy, err := stream.GetMsg(ctx, 1)
	check(t, err)
	if bytes.Contains(rawHappy.Data, []byte(happyEmail)) || !bytes.Equal(rawHappy.Data, append([]byte{10, 36}, happyID...)) {
		t.Fatal("stream payload leaked PII or differed from invitation ID")
	}

	happyMeta, err := contract.Created.Parse(event.Message{Subject: rawHappy.Subject, Header: rawHappy.Header, Data: rawHappy.Data})
	check(t, err)
	happyOccurredAt, err := happyMeta.OccurredAt()
	check(t, err)
	runSubscriberUntil(`SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
		AND (SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$2 AND status='pending'
			AND delivery_key='invitation:'||$2::text AND send_by = $3::timestamptz + interval '24 hours')
		AND (SELECT count(*)=1 FROM app.river_job WHERE queue='mail' AND state='available')`,
		happyEventID, happyID, happyOccurredAt)

	happyDelivery := inbox.Delivery{
		LogicalConsumer: "mail.invitation_created", Stream: contract.Stream, Generation: generation, Sequence: 1,
		Message: event.Message{Subject: rawHappy.Subject, Header: rawHappy.Header, Data: rawHappy.Data},
	}
	check(t, pgx.BeginFunc(ctx, mailWorkerPool, func(tx pgx.Tx) error {
		ok, err := mailsub.Match(ctx, tx, happyDelivery)
		if err != nil || !ok {
			t.Fatalf("mailsub.Match pending = (%v, %v), want (true, nil)", ok, err)
		}
		return nil
	}))

	unappliedEvt := uuid.NewV7()
	unappliedInv := uuid.New().String()
	unappliedMsg, err := contract.Created.Encode(unappliedEvt.String(), unappliedInv, 1, time.Now(), append([]byte{10, byte(len(unappliedInv))}, unappliedInv...))
	check(t, err)
	check(t, pgx.BeginFunc(ctx, mailWorkerPool, func(tx pgx.Tx) error {
		ok, err := mailsub.Match(ctx, tx, inbox.Delivery{
			LogicalConsumer: "mail.invitation_created", Stream: contract.Stream, Generation: generation, Sequence: 99,
			Message: unappliedMsg,
		})
		if err != nil || ok {
			t.Fatalf("mailsub.Match unapplied = (%v, %v), want (false, nil)", ok, err)
		}
		if _, err := mailsub.Match(ctx, tx, inbox.Delivery{
			LogicalConsumer: "mail.invitation_created", Stream: contract.Stream, Generation: generation, Sequence: 99,
			Message: event.Message{Subject: contract.Created.Subject, Data: []byte{0xff}},
		}); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("mailsub.Match invalid = %v, want event.ErrInvalid", err)
		}
		mismatchHdr := nats.Header(http.Header(rawHappy.Header).Clone())
		mismatchHdr["ce-subject"] = []string{unappliedInv}
		if _, err := mailsub.Match(ctx, tx, inbox.Delivery{
			LogicalConsumer: "mail.invitation_created", Stream: contract.Stream, Generation: generation, Sequence: 1,
			Message: event.Message{Subject: rawHappy.Subject, Header: mismatchHdr, Data: append([]byte{10, byte(len(unappliedInv))}, unappliedInv...)},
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
		tx, err := mailAdmin.Begin(ctx)
		check(t, err)
		_, err = tx.Exec(ctx, tc.sql, happyID)
		check(t, err)
		ok, matchErr := mailsub.Match(ctx, tx, happyDelivery)
		check(t, tx.Rollback(ctx))
		if ok || !errors.Is(matchErr, tc.want) {
			t.Fatalf("mailsub.Match %s = (%v, %v), want (false, %v)", tc.name, ok, matchErr, tc.want)
		}
	}

	happyDelID := deliveryIDFor(happyID)
	var prepareSawUnlocked atomic.Bool
	runOutsideTx, stopOutsideTx := context.WithCancel(ctx)
	outsideDone := make(chan error, 1)
	reg := jobs.NewRegistry()
	jobs.Register(reg, mailenqueue.Queue, 1, &mailworker.Worker{
		Pool:      mailWorkerPool,
		Transport: resendClient,
		Prepare: func(pctx context.Context, d mailworker.Delivery) (mailworker.Prepared, error) {
			lockTx, err := mailWorkerPool.Begin(pctx)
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
			reply, err := sourceClient.GetInvitationMailData(pctx, &invmailv1.GetInvitationMailDataRequest{InvitationId: new(d.SourceID)})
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
	go func() { outsideDone <- jobs.Run(runOutsideTx, mailWorkerPool, reg) }()
	awaitSQL(t, ctx, mailAdmin, `SELECT d.status='accepted' AND d.provider_name='resend' AND d.provider_message_id IS NOT NULL
		AND d.attempt_count=1 AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, happyDelID)
	stopOutsideTx()
	check(t, <-outsideDone)
	if !prepareSawUnlocked.Load() {
		t.Fatal("Prepare did not confirm app.mail_deliveries row was unlocked during Prepare")
	}
	sentHappy, ok := mailSrv.ByKey(happyDelID)
	if !ok || len(sentHappy.To) != 1 || sentHappy.To[0] != happyEmail || !strings.Contains(sentHappy.Text, happyID) {
		t.Fatalf("unexpected happy email: ok=%v msg=%+v", ok, sentHappy)
	}
	check(t, pgx.BeginFunc(ctx, mailWorkerPool, func(tx pgx.Tx) error {
		ok, err := mailsub.Match(ctx, tx, happyDelivery)
		if err != nil || !ok {
			t.Fatalf("mailsub.Match accepted = (%v, %v), want (true, nil)", ok, err)
		}
		return nil
	}))

	specConflictInvID := uuid.New().String()
	_, err = mailAdmin.Exec(ctx, `INSERT INTO app.mail_deliveries
		(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
		VALUES ($1, $2, 'other_kind', $3, 'invitation', 1, now() + interval '1 hour')`,
		uuid.NewV7(), "invitation:"+specConflictInvID, specConflictInvID)
	check(t, err)
	specConflictEvt := uuid.NewV7()
	specConflictBytes := append([]byte{10, byte(len(specConflictInvID))}, specConflictInvID...)
	specConflictMsg, err := contract.Created.Encode(specConflictEvt.String(), specConflictInvID, 1, time.Now(), specConflictBytes)
	check(t, err)
	specAck, err := publisher.Publish(ctx, contract.Stream, &nats.Msg{
		Subject: specConflictMsg.Subject, Header: specConflictMsg.Header, Data: specConflictMsg.Data,
	})
	check(t, err)
	runSubscriberUntil(`SELECT count(*)=1 FROM app.inbox_quarantine
		WHERE event_id=$1 AND failure_code='conflict' AND stream_sequence=$2`, specConflictEvt.String(), specAck.Sequence)
	expect(t, mailAdmin, `SELECT NOT EXISTS(SELECT FROM app.inbox WHERE event_id=$1)`, specConflictEvt.String())

	const rpcDownEmail = "rpc-down@example.test"
	rpcDownID := postInvitation(uuid.New().String(), rpcDownEmail)
	var rpcDownEventID string
	check(t, invAdmin.QueryRow(ctx, `SELECT args->>'event_id' FROM app.river_job
		WHERE queue='publish' AND args#>>'{immutable_attributes,ce-subject,0}'=$1`, rpcDownID).Scan(&rpcDownEventID))
	runRelayUntil(`SELECT state='completed' FROM app.river_job WHERE args->>'event_id'=$1`, rpcDownEventID)

	rpcServer.stop(t)
	rpcServer = nil
	runSubscriberUntil(`SELECT EXISTS(SELECT FROM app.inbox WHERE event_id=$1)
		AND EXISTS(SELECT FROM app.mail_deliveries WHERE source_id=$2 AND status='pending')`, rpcDownEventID, rpcDownID)
	rpcDownDelID := deliveryIDFor(rpcDownID)
	callsBeforeRPCDown := mailSrv.Calls()
	runMailWorkerUntil(`SELECT d.status='retryable' AND d.uncertain_since IS NULL
		AND d.last_error_code='mail_source_unavailable' AND d.attempt_count=0
		AND j.state='retryable'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, rpcDownDelID)
	if mailSrv.Calls() != callsBeforeRPCDown {
		t.Fatalf("unavailable owner RPC still contacted mail provider (%d calls)", mailSrv.Calls()-callsBeforeRPCDown)
	}

	recoverBin := filepath.Join(certDir, "mail-recover")
	build = exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-o", recoverBin, "../events/mail/cmd/mail-recover")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build mail recovery: %v\n%s", err, out)
	}
	current, err := mailrecover.Inspect(ctx, mailWorkerPool, rpcDownDelID, mailrecover.Handler{})
	check(t, err)
	if current.Status != "retryable" || current.JobState != "retryable" || current.JobAttempt < 1 || current.AttemptCount != 0 {
		t.Fatal("expected a retryable source failure without a send attempt")
	}
	approval := mailrecover.Approval{
		ID: uuid.New().String(), DeliveryID: rpcDownDelID, Action: mailrecover.ActionRetry,
		Actor: "operator", Reason: "source restored", Budget: 1,
		ExpectedStatus: current.Status, ExpectedJobState: current.JobState, ExpectedJobAttempt: current.JobAttempt,
	}
	approvalFile := filepath.Join(certDir, "decision.json")
	decision, err := json.Marshal(approval)
	check(t, err)
	check(t, os.WriteFile(approvalFile, decision, 0o600))
	recoveryFile := filepath.Join(certDir, "mail-recovery.json")
	settings, err := json.Marshal(map[string]any{
		"Postgres": cluster.Config("mail_worker"), "ApprovalFile": approvalFile, "Operator": approval.Actor,
		"Source": map[string]any{"Target": rpcAddr, "ServerName": "invitations-mail.test", "TimeoutMillis": 1500},
		"WorkloadTLS": peer.TLS{
			CAFile:   filepath.Join(certDir, "ca.pem"),
			CertFile: filepath.Join(certDir, "mail-worker.test.pem"), KeyFile: filepath.Join(certDir, "mail-worker.test.key"),
		},
	})
	check(t, err)
	check(t, os.WriteFile(recoveryFile, settings, 0o600))
	retry := func() ([]byte, error) {
		return exec.CommandContext(ctx, recoverBin, "-f", recoveryFile).Output()
	}
	if _, err := retry(); err == nil {
		t.Fatal("retry approved without the invitation owner")
	}
	expect(t, mailAdmin, "SELECT count(*)=0 FROM app.mail_delivery_recovery WHERE decision_id=$1", approval.ID)
	rpcServer = startMailRPC()
	awaitCond(t, ctx, "mail RPC recovered", func() bool { return rpcclient.Ready(ctx, workerConn) })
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
	expect(t, mailAdmin, "SELECT count(*)=1 FROM app.mail_delivery_recovery WHERE decision_id=$1", approval.ID)
	runMailWorkerUntil(`SELECT status='accepted' AND attempt_count=1 FROM app.mail_deliveries WHERE delivery_id=$1`, rpcDownDelID)
	if sent, ok := mailSrv.ByKey(rpcDownDelID); !ok || sent.To[0] != rpcDownEmail {
		t.Fatalf("rpc-down recovery email missing: ok=%v msg=%+v", ok, sent)
	}

	const revokedPreEmail = "revoked-pre@example.test"
	revokedPreID := postInvitation(uuid.New().String(), revokedPreEmail)
	var revokedPreEventID string
	check(t, invAdmin.QueryRow(ctx, `SELECT args->>'event_id' FROM app.river_job
		WHERE queue='publish' AND args#>>'{immutable_attributes,ce-subject,0}'=$1`, revokedPreID).Scan(&revokedPreEventID))
	runRelayUntil(`SELECT state='completed' FROM app.river_job WHERE args->>'event_id'=$1`, revokedPreEventID)
	runSubscriberUntil(`SELECT EXISTS(SELECT FROM app.mail_deliveries WHERE source_id=$1 AND status='pending')`, revokedPreID)
	revokedPreDelID := deliveryIDFor(revokedPreID)
	_, err = invAdmin.Exec(ctx, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", revokedPreID)
	check(t, err)
	revokedReply, err := sourceClient.GetInvitationMailData(ctx, &invmailv1.GetInvitationMailDataRequest{
		InvitationId: new(revokedPreID),
	})
	check(t, err)
	if revokedReply.GetStatus() != invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_REVOKED || revokedReply.RecipientEmail != nil {
		t.Fatalf("revoked RPC reply leaked email or wrong status: %+v", revokedReply)
	}
	callsBeforeRevokedPre := mailSrv.Calls()
	runMailWorkerUntil(`SELECT d.status='cancelled' AND d.cancel_reason='revoked'
		AND d.uncertain_since IS NULL AND d.attempt_count=0 AND d.finalized_at IS NOT NULL
		AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, revokedPreDelID)
	if mailSrv.Calls() != callsBeforeRevokedPre {
		t.Fatalf("revoked invitation contacted mail provider (%d calls)", mailSrv.Calls()-callsBeforeRevokedPre)
	}

	missingEvtID := uuid.NewV7()
	missingInvID := uuid.New().String()
	missingMsg, err := contract.Created.Encode(missingEvtID.String(), missingInvID, 1, time.Now(),
		append([]byte{10, byte(len(missingInvID))}, missingInvID...))
	check(t, err)
	_, err = publisher.Publish(ctx, contract.Stream, &nats.Msg{
		Subject: missingMsg.Subject, Header: missingMsg.Header, Data: missingMsg.Data,
	})
	check(t, err)
	runSubscriberUntil(`SELECT EXISTS(SELECT FROM app.mail_deliveries WHERE source_id=$1 AND status='pending')`, missingInvID)
	missingDelID := deliveryIDFor(missingInvID)
	callsBeforeMissing := mailSrv.Calls()
	runMailWorkerUntil(`SELECT d.status='cancelled' AND d.cancel_reason='not_found'
		AND d.uncertain_since IS NULL AND d.attempt_count=0 AND d.finalized_at IS NOT NULL
		AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, missingDelID)
	if mailSrv.Calls() != callsBeforeMissing {
		t.Fatalf("missing invitation contacted mail provider (%d calls)", mailSrv.Calls()-callsBeforeMissing)
	}

	const revokedPostEmail = "revoked-post@example.test"
	revokedPostID := postInvitation(uuid.New().String(), revokedPostEmail)
	var revokedPostEventID string
	check(t, invAdmin.QueryRow(ctx, `SELECT args->>'event_id' FROM app.river_job
		WHERE queue='publish' AND args#>>'{immutable_attributes,ce-subject,0}'=$1`, revokedPostID).Scan(&revokedPostEventID))
	runRelayUntil(`SELECT state='completed' FROM app.river_job WHERE args->>'event_id'=$1`, revokedPostEventID)
	runSubscriberUntil(`SELECT EXISTS(SELECT FROM app.mail_deliveries WHERE source_id=$1 AND status='pending')`, revokedPostID)
	revokedPostDelID := deliveryIDFor(revokedPostID)
	mailSrv.QueueFor(revokedPostDelID, mailtest.Action{DropAfterAccept: true})
	runMailWorkerUntil(`SELECT status='uncertain' AND uncertain_since IS NOT NULL AND attempt_count=1
		FROM app.mail_deliveries WHERE delivery_id=$1`, revokedPostDelID)
	_, err = invAdmin.Exec(ctx, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", revokedPostID)
	check(t, err)
	_, err = mailAdmin.Exec(ctx, `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1`, revokedPostDelID)
	check(t, err)
	callsBeforeRevokedPost := mailSrv.Calls()
	runMailWorkerUntil(`SELECT d.status='needs_reconciliation' AND d.last_error_code='mail_revoked_after_uncertain'
		AND d.attempt_count=1 AND j.state='cancelled'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, revokedPostDelID)
	if mailSrv.Calls() != callsBeforeRevokedPost {
		t.Fatalf("revoked-after-uncertain made %d extra provider calls, want 0", mailSrv.Calls()-callsBeforeRevokedPost)
	}

	subBin := filepath.Join(certDir, "mail-subscriber")
	build = exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-o", subBin, "../events/mail/cmd/subscriber")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build mail subscriber: %v\n%s", err, out)
	}
	subCfgRaw, err := json.Marshal(map[string]any{
		"Postgres":        cluster.Config("mail_worker"),
		"JetStream":       brokerSrv.Config(broker.MailSubscriber),
		"LogicalConsumer": mailsub.LogicalConsumer,
		"Durable":         mailsub.DefaultDurable,
		"Generation":      generation,
	})
	check(t, err)
	subCfgPath := filepath.Join(certDir, "mail-subscriber.yaml")
	check(t, os.WriteFile(subCfgPath, subCfgRaw, 0o600))

	const cmdSubEmail = "cmd-sub@example.test"
	cmdSubID := postInvitation(uuid.New().String(), cmdSubEmail)
	var cmdSubEventID string
	check(t, invAdmin.QueryRow(ctx, `SELECT args->>'event_id' FROM app.river_job
		WHERE queue='publish' AND args#>>'{immutable_attributes,ce-subject,0}'=$1`, cmdSubID).Scan(&cmdSubEventID))
	runRelayUntil(`SELECT state='completed' FROM app.river_job WHERE args->>'event_id'=$1`, cmdSubEventID)

	provisioner2 := connect(t, brokerSrv, broker.Provisioner)
	mailSubObs, err := provisioner2.JS.Consumer(ctx, contract.Stream, mailsub.DefaultDurable)
	check(t, err)
	infoBeforeCmd, err := mailSubObs.Info(ctx)
	check(t, err)
	if infoBeforeCmd.NumPending != 1 {
		t.Fatalf("expected 1 pending delivery for mail-subscriber binary, got %+v", infoBeforeCmd)
	}

	subProc := &childProc{cmd: exec.Command(subBin, "-f", subCfgPath)}
	subProc.cmd.Stdout, subProc.cmd.Stderr = &subProc.logs, &subProc.logs
	check(t, subProc.cmd.Start())
	t.Cleanup(func() {
		if subProc.cmd != nil {
			subProc.stop(t)
		}
	})
	awaitSQL(t, ctx, mailAdmin, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
		AND (SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$2 AND status='pending')`, cmdSubEventID, cmdSubID)
	awaitCond(t, ctx, "mail-subscriber binary acknowledged delivery", func() bool {
		cur, err := mailSubObs.Info(ctx)
		return err == nil && cur.Delivered.Consumer == infoBeforeCmd.Delivered.Consumer+1 && cur.NumPending == 0 && cur.NumAckPending == 0
	})
	subLogs := subProc.stop(t)
	readyIdx := strings.Index(subLogs, "mail_subscriber_ready")
	stopIdx := strings.Index(subLogs, "mail_subscriber_stopping")
	drainIdx := strings.Index(subLogs, "mail_subscriber_drained")
	if readyIdx < 0 || stopIdx <= readyIdx || drainIdx <= stopIdx {
		t.Fatalf("mail-subscriber binary lifecycle order mismatch:\n%s", subLogs)
	}
	cmdSubDelID := deliveryIDFor(cmdSubID)
	workerBin := filepath.Join(certDir, "mail-worker")
	build = exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-o", workerBin, "../events/mail/cmd/worker")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build mail worker: %v\n%s", err, out)
	}
	workerCfgRaw, err := json.Marshal(map[string]any{
		"Postgres": cluster.Config("mail_worker"),
		"Source": map[string]any{
			"Target":        rpcAddr,
			"ServerName":    "invitations-mail.test",
			"TimeoutMillis": 1500,
		},
		"WorkloadTLS": peer.TLS{
			CAFile:   filepath.Join(certDir, "ca.pem"),
			CertFile: filepath.Join(certDir, "mail-worker.test.pem"),
			KeyFile:  filepath.Join(certDir, "mail-worker.test.key"),
		},
		"Mail": mailSrv.Config("Invitations <no-reply@example.test>"),
	})
	check(t, err)
	workerCfgPath := filepath.Join(certDir, "mail-worker.yaml")
	check(t, os.WriteFile(workerCfgPath, workerCfgRaw, 0o600))
	workerProc := &childProc{cmd: exec.Command(workerBin, "-f", workerCfgPath)}
	workerProc.cmd.Stdout, workerProc.cmd.Stderr = &workerProc.logs, &workerProc.logs
	check(t, workerProc.cmd.Start())
	t.Cleanup(func() {
		if workerProc.cmd != nil {
			workerProc.stop(t)
		}
	})
	awaitSQL(t, ctx, mailAdmin, `SELECT d.status='accepted' AND d.provider_name='resend' AND d.provider_message_id IS NOT NULL
		AND d.attempt_count=1 AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, cmdSubDelID)
	workerLogs := workerProc.stop(t)
	if strings.Contains(workerLogs, cmdSubEmail) {
		t.Fatalf("mail-worker binary logs leaked recipient email:\n%s", workerLogs)
	}
	expect(t, mailAdmin, `SELECT NOT EXISTS (SELECT FROM app.river_leader)`)
	if sent, ok := mailSrv.ByKey(cmdSubDelID); !ok || len(sent.To) != 1 || sent.To[0] != cmdSubEmail {
		t.Fatalf("mail-worker binary email missing: ok=%v msg=%+v", ok, sent)
	}
}

func awaitSQL(t *testing.T, ctx context.Context, conn *pgx.Conn, query string, args ...any) {
	t.Helper()
	timeout := 15 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		timeout = min(timeout, max(time.Until(deadline), time.Millisecond))
	}
	pgtest.AwaitSQL(t, conn, timeout, 25*time.Millisecond, query, args...)
}

func awaitCond(t *testing.T, ctx context.Context, desc string, checkFn func() bool) {
	t.Helper()
	pending := errors.New("condition not yet satisfied")
	if _, err := backoff.Retry(ctx, func() (struct{}, error) {
		if checkFn() {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("timed out waiting for %s: %v", desc, err)
	}
}

func jsonString(t *testing.T, s string) string {
	t.Helper()
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}
