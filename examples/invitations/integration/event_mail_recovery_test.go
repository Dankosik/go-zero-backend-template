//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/invitations/events/contract"
	mailsub "example.com/backend/examples/invitations/events/mail/subscriber"
	mailwkr "example.com/backend/examples/invitations/events/mail/worker"
	"example.com/backend/examples/invitations/events/producer"
	relayworker "example.com/backend/examples/invitations/events/worker"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/examples/invitations/rpc/mailserver"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

type queryRowHookTx struct {
	pgx.Tx
	onQuery func(sql string, args []any)
}

func (tx *queryRowHookTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if tx.onQuery != nil {
		tx.onQuery(sql, args)
	}
	return tx.Tx.QueryRow(ctx, sql, args...)
}

func TestMailMatchReadCommittedAndConflictAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	cluster := pgtest.Start(t)
	provisionMailDB(t, cluster)

	admin := connectConn(t, cluster.AdminDSN("mail"))
	pool := openWorkerPool(t, "mail", cluster.Config("mail_worker"))

	apply, err := mailsub.NewApply()
	check(t, err)

	t.Run("pending_to_accepted_and_job_cleanup_race", func(t *testing.T) {
		eventID := uuid.NewV7()
		invID := uuid.NewV7().String()
		msg, err := contract.EncodeCreated(eventID.String(), invID, time.Now().UTC())
		check(t, err)
		d := inbox.Delivery{
			LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: 1, Message: msg,
		}
		check(t, inbox.Process(ctx, pool, d, apply))

		mailSrv := mailtest.Start(t)
		resendClient := newResendClient(t, mailSrv.Config("Invitations <no-reply@example.test>"))

		completeAndClean := func() {
			reg := jobs.NewRegistry()
			reg.SetStopBudget(mailworker.DefaultSoftStop, mailworker.DefaultDrain)
			jobs.Register(reg, mailenqueue.Queue, 1, &mailworker.Worker{
				Pool: pool, Transport: resendClient, SendTimeout: 2 * time.Second,
				PrepareTx: func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
					return mailworker.Ready("race@example.test", mailtemplate.Rendered{
						Subject: "Invitation", Text: "Hello", HTML: "<p>Hello</p>",
					}), nil
				},
			})
			done, errFn, stopRun := startBackground(t, ctx, func(runCtx context.Context) error {
				return jobs.Run(runCtx, pool, reg)
			})
			awaitSQLOrDone(t, ctx, admin, done, errFn, 15*time.Second, 25*time.Millisecond, `SELECT d.status='accepted' AND j.state='completed'
				FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
				WHERE d.source_id=$1`, invID)
			check(t, stopRun())
			_, err := admin.Exec(ctx, `DELETE FROM app.river_job
				WHERE queue=$1 AND state='completed'
				  AND args @> jsonb_build_object('delivery_id', (SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$2))`,
				mailenqueue.Queue, invID)
			check(t, err)
		}

		deliveryQueries := 0
		triggered := false
		check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SET LOCAL idle_in_transaction_session_timeout = '30s'"); err != nil {
				return err
			}
			hooked := &queryRowHookTx{
				Tx: tx,
				onQuery: func(sql string, _ []any) {
					if strings.Contains(sql, "FROM app.mail_deliveries") || strings.Contains(sql, "FROM app.river_job") {
						deliveryQueries++
					}
					if !triggered && strings.Contains(sql, "FROM app.river_job") {
						triggered = true
						completeAndClean()
					}
				},
			}
			matched, matchErr := mailsub.Match(ctx, hooked, d)
			if matchErr != nil || !matched {
				t.Fatalf("Match during pending->accepted+cleanup race = (%v, %v), want (true, nil)", matched, matchErr)
			}
			return nil
		}))
		if !triggered || deliveryQueries != 1 {
			t.Fatalf("expected single combined delivery+job query after trigger: triggered=%v queries=%d", triggered, deliveryQueries)
		}
		if mailSrv.Calls() != 1 {
			t.Fatalf("expected 1 provider call, got %d", mailSrv.Calls())
		}
	})

	t.Run("concurrent_delivery_between_inbox_and_mail_read", func(t *testing.T) {
		eventID := uuid.NewV7()
		invID := uuid.NewV7().String()
		msg, err := contract.EncodeCreated(eventID.String(), invID, time.Now().UTC())
		check(t, err)
		d := inbox.Delivery{
			LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: 2, Message: msg,
		}
		delivered := false
		check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SET LOCAL idle_in_transaction_session_timeout = '30s'"); err != nil {
				return err
			}
			hooked := &queryRowHookTx{
				Tx: tx,
				onQuery: func(sql string, _ []any) {
					if !delivered && strings.Contains(sql, "FROM app.mail_deliveries") {
						delivered = true
						check(t, inbox.Process(ctx, pool, d, apply))
					}
				},
			}
			matched, matchErr := mailsub.Match(ctx, hooked, d)
			if matchErr != nil || !matched {
				t.Fatalf("Match during concurrent ordinary delivery = (%v, %v), want (true, nil)", matched, matchErr)
			}
			return nil
		}))
		if !delivered {
			t.Fatal("concurrent delivery hook did not run")
		}
	})

	t.Run("conflicting_delivery_refused_before_spending_redrive_budget", func(t *testing.T) {
		invID := uuid.NewV7().String()
		_, err := admin.Exec(ctx, `INSERT INTO app.mail_deliveries
			(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
			VALUES ($1, $2, 'other_kind', $3, 'invitation', 1, now() + interval '1 hour')`,
			uuid.NewV7(), "invitation:"+invID, invID)
		check(t, err)

		eventID := uuid.NewV7()
		msg, err := contract.EncodeCreated(eventID.String(), invID, time.Now().UTC())
		check(t, err)
		d := inbox.Delivery{
			LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: 3, Message: msg, Final: true,
		}
		check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
			return inbox.CaptureTx(ctx, tx, d, inbox.Missing)
		}))
		var caseID string
		check(t, admin.QueryRow(ctx, "SELECT quarantine_id::text FROM app.inbox_quarantine WHERE stream_sequence=3").Scan(&caseID))

		_, err = redrive.Run(ctx, pool, redrive.Approval{
			ID: uuid.NewV7().String(), Actor: "ops-mail", Consumer: mailsub.LogicalConsumer,
			CaseID: caseID, Action: redrive.ActionRedrive, Reason: "attempt redrive against conflicting delivery", Budget: 1,
		}, redrive.Handler{Apply: apply, Match: mailsub.Match})
		if !errors.Is(err, redrive.ErrDenied) {
			t.Fatalf("redrive with conflicting existing delivery = %v, want redrive.ErrDenied", err)
		}
		expect(t, admin, `SELECT count(*)=1 AND bool_and(result='refused')
			FROM app.inbox_recovery WHERE quarantine_id=$1`, caseID)
	})
}

type eventMailRecoverySuite struct {
	cluster        *pgtest.Cluster
	brokerSrv      *broker.Server
	mailSrv        *mailtest.Server
	invAdmin       *pgx.Conn
	mailAdmin      *pgx.Conn
	invAppPool     *pgxpool.Pool
	invWorkerPool  *pgxpool.Pool
	mailWorkerPool *pgxpool.Pool
	publisher      *jetstream.Client
	provisioner    *jetstream.Client
	certDir        string
	reconcileBin   string
	redriveBin     string
	reconcileCfg   string
	sourceClient   invmailv1.InvitationsMailServiceClient
	resendClient   *resend.Client
	enqueueEvent   func(context.Context, pgx.Tx, string) error
	teamID         string
	creatorID      string
}

func newEventMailRecoverySuite(t *testing.T) *eventMailRecoverySuite {
	t.Helper()
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../events")
	provisionMailDB(t, cluster)

	invAdmin := connectConn(t, cluster.AdminDSN("invitations"))
	mailAdmin := connectConn(t, cluster.AdminDSN("mail"))
	invAppPool := openPool(t, "invitations", cluster.Config("invitations_app"))
	invWorkerPool := openWorkerPool(t, "invitations", cluster.Config("invitations_worker"))
	mailWorkerPool := openWorkerPool(t, "mail", cluster.Config("mail_worker"))

	brokerSrv := broker.StartInvitations(t)
	certDir := t.TempDir()
	check(t, mtls.WriteServer(certDir, "invitations-mail.test", time.Now(), "mail-worker.test"))
	rpcAddr := freeAddress(t)
	sourceBin := buildBinary(t, certDir, "mail-source", "../events/cmd/mail-source")
	reconcileBin := buildBinary(t, certDir, "inbox-reconcile", "../events/mail/cmd/inbox-reconcile")
	redriveBin := buildBinary(t, certDir, "inbox-redrive", "../events/mail/cmd/inbox-redrive")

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
	sourceProc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 6 * time.Second}, sourceBin, "-f", sourceCfgPath)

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
	readyCtx, readyCancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer readyCancel()
	awaitCondOrDone(t, readyCtx, "mail RPC ready", sourceProc.Done(), sourceProc.Wait, func() bool {
		return rpcclient.Ready(readyCtx, workerConn)
	})

	mailSrv := mailtest.Start(t)
	resendClient := newResendClient(t, mailSrv.Config("Invitations <no-reply@example.test>"))
	enqueueEvent, err := producer.New()
	check(t, err)

	s := &eventMailRecoverySuite{
		cluster:        cluster,
		brokerSrv:      brokerSrv,
		mailSrv:        mailSrv,
		invAdmin:       invAdmin,
		mailAdmin:      mailAdmin,
		invAppPool:     invAppPool,
		invWorkerPool:  invWorkerPool,
		mailWorkerPool: mailWorkerPool,
		publisher:      connect(t, brokerSrv, broker.Publisher),
		provisioner:    connect(t, brokerSrv, broker.Provisioner),
		certDir:        certDir,
		reconcileBin:   reconcileBin,
		redriveBin:     redriveBin,
		sourceClient:   invmailv1.NewInvitationsMailServiceClient(workerConn),
		resendClient:   resendClient,
		enqueueEvent:   enqueueEvent,
		teamID:         uuid.NewV7().String(),
		creatorID:      uuid.NewV7().String(),
	}
	s.reconcileCfg = s.writeReconcileCfg(t, "reconcile-g1.json", broker.Recovery, "g1")
	return s
}

func (s *eventMailRecoverySuite) writeReconcileCfg(t *testing.T, name, role, gen string) string {
	t.Helper()
	return writeJSONFile(t, s.certDir, name, map[string]any{
		"Postgres":        s.cluster.Config("mail_worker"),
		"JetStream":       s.brokerSrv.Config(role),
		"LogicalConsumer": mailsub.LogicalConsumer,
		"Durable":         mailsub.DefaultDurable,
		"Generation":      gen,
	})
}

func (s *eventMailRecoverySuite) runReconcile(t *testing.T, cfgPath string, args ...string) reconcile.Report {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), s.reconcileBin, append([]string{"-f", cfgPath}, args...)...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("inbox-reconcile %v: %v\nstdout: %s\nstderr: %s", args, err, stdout.String(), stderr.String())
	}
	var rep reconcile.Report
	check(t, json.Unmarshal(stdout.Bytes(), &rep))
	return rep
}

func (s *eventMailRecoverySuite) runReconcileFail(t *testing.T, cfgPath string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), s.reconcileBin, append([]string{"-f", cfgPath}, args...)...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err == nil {
		t.Fatalf("expected inbox-reconcile %v to fail, got stdout=%s stderr=%s", args, stdout.String(), stderr.String())
	}
	if stdout.Len() != 0 {
		t.Fatalf("failed inbox-reconcile wrote to stdout: %q", stdout.String())
	}
	return stderr.String()
}

func (s *eventMailRecoverySuite) runRedrive(ctx context.Context, a redrive.Approval) (redrive.Report, []byte, error) {
	raw, err := json.Marshal(map[string]any{"Postgres": s.cluster.Config("mail_worker"), "Approval": a})
	if err != nil {
		return redrive.Report{}, nil, err
	}
	cfgPath := filepath.Join(s.certDir, "redrive-"+a.ID+".json")
	if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
		return redrive.Report{}, nil, err
	}
	cmd := exec.CommandContext(ctx, s.redriveBin, "-f", cfgPath)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return redrive.Report{}, stderr.Bytes(), err
	}
	var rep redrive.Report
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
		return redrive.Report{}, stderr.Bytes(), err
	}
	return rep, stdout.Bytes(), nil
}

func (s *eventMailRecoverySuite) createAndPublish(t *testing.T, recipient string) (string, string, uint64) {
	t.Helper()
	ctx := t.Context()
	invID := uuid.NewV7().String()
	check(t, pgx.BeginFunc(ctx, s.invAppPool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO app.invitations (team_id, id, created_by, email) VALUES ($1,$2,$3,$4)`,
			s.teamID, invID, s.creatorID, recipient); err != nil {
			return err
		}
		return s.enqueueEvent(ctx, tx, invID)
	}))
	var eventID string
	check(t, s.invAdmin.QueryRow(ctx, `SELECT args->>'event_id' FROM app.river_job
		WHERE queue='publish' AND args#>>'{immutable_attributes,ce-subject,0}'=$1`, invID).Scan(&eventID))
	done, errFn, stopRun := startBackground(t, ctx, func(runCtx context.Context) error {
		return relayworker.Run(runCtx, s.invWorkerPool, s.publisher.Publish)
	})
	awaitSQLOrDone(t, ctx, s.invAdmin, done, errFn, 15*time.Second, 25*time.Millisecond, `SELECT state='completed'
		AND (metadata->'publication'->>'sequence')::bigint > 0 FROM app.river_job WHERE args->>'event_id'=$1`, eventID)
	check(t, stopRun())
	var seq uint64
	check(t, s.invAdmin.QueryRow(ctx, `SELECT (metadata->'publication'->>'sequence')::bigint
		FROM app.river_job WHERE args->>'event_id'=$1`, eventID).Scan(&seq))
	return invID, eventID, seq
}

func (s *eventMailRecoverySuite) exhaustMailConsumer(t *testing.T, seq uint64) js.Stream {
	t.Helper()
	ctx := t.Context()
	subClient := connect(t, s.brokerSrv, broker.MailSubscriber)
	cons, err := subClient.Bind(ctx, jetstream.ConsumerSpec{Stream: contract.Stream, Durable: mailsub.DefaultDurable, Subject: contract.Created.Subject, HandlerBudget: inbox.HandlerBudget})
	check(t, err)
	alerts, err := s.provisioner.JS.Stream(ctx, "JS_ADVISORIES")
	check(t, err)
	beforeAlerts, err := alerts.Info(ctx)
	check(t, err)
	limit := uint64(cons.CachedInfo().Config.MaxDeliver)
	for attempt := uint64(1); attempt <= limit; attempt++ {
		batch, err := cons.Fetch(1, js.FetchMaxWait(2*time.Second), js.FetchMaxBytes(cons.CachedInfo().Config.MaxRequestMaxBytes))
		check(t, err)
		msg := <-batch.Messages()
		if msg == nil {
			t.Fatalf("missing delivery seq=%d attempt=%d: %v", seq, attempt, batch.Error())
		}
		md, err := msg.Metadata()
		check(t, err)
		if md.Sequence.Stream != seq || md.NumDelivered != attempt {
			t.Fatalf("unexpected delivery metadata: %+v (want seq=%d attempt=%d)", md, seq, attempt)
		}
		if attempt < limit {
			check(t, msg.Nak())
		}
	}
	subClient.Conn.Close()
	awaitCond(t, ctx, "max deliveries advisory", func() bool {
		info, err := alerts.Info(ctx)
		return err == nil && info.State.LastSeq > beforeAlerts.State.LastSeq
	})
	checkClient := connect(t, s.brokerSrv, broker.MailSubscriber)
	checkCons, err := checkClient.Bind(ctx, jetstream.ConsumerSpec{Stream: contract.Stream, Durable: mailsub.DefaultDurable, Subject: contract.Created.Subject, HandlerBudget: inbox.HandlerBudget})
	check(t, err)
	awaitCond(t, ctx, "consumer exhausted", func() bool {
		info, err := checkCons.Info(ctx)
		return err == nil && info.NumPending == 0 && info.NumAckPending == 0
	})
	return alerts
}

func (s *eventMailRecoverySuite) runMailWorkerUntil(t *testing.T, cond string, args ...any) {
	t.Helper()
	done, errFn, stopRun := startBackground(t, t.Context(), func(runCtx context.Context) error {
		return mailwkr.Run(runCtx, s.mailWorkerPool, s.resendClient, s.sourceClient, 1, 1500*time.Millisecond, 2*time.Second)
	})
	awaitSQLOrDone(t, t.Context(), s.mailAdmin, done, errFn, 15*time.Second, 25*time.Millisecond, cond, args...)
	check(t, stopRun())
}

func TestEventMailReconcileAndRedrive(t *testing.T) {
	s := newEventMailRecoverySuite(t)
	t.Run("reconcileAccessAndRoleGuards", s.testReconcileAccessAndRoleGuards)
	t.Run("lostFinalDeliveryCaptureAndRedrive", s.testLostFinalDeliveryCaptureAndRedrive)
	t.Run("advisoryRaceAndUncertainDuplicateGuard", s.testAdvisoryRaceAndUncertainDuplicateGuard)
}

func (s *eventMailRecoverySuite) testReconcileAccessAndRoleGuards(t *testing.T) {
	ctx := t.Context()
	const reconcileAccessErr = "mail_reconcile_access_failed"
	_, err := s.mailAdmin.Exec(ctx, "REVOKE INSERT (reason) ON app.inbox_reconcile_gaps FROM mail_worker")
	check(t, err)
	defer func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		_, _ = s.mailAdmin.Exec(cleanCtx, "GRANT INSERT (reason) ON app.inbox_reconcile_gaps TO mail_worker")
	}()
	out := s.runReconcileFail(t, s.reconcileCfg, "-init", "-start", "1", "-window", "5m")
	_, err = s.mailAdmin.Exec(ctx, "GRANT INSERT (reason) ON app.inbox_reconcile_gaps TO mail_worker")
	check(t, err)
	if !strings.Contains(out, reconcileAccessErr) {
		t.Fatalf("revoked gap_insert_reason output = %q, want %q", out, reconcileAccessErr)
	}

	mailSubRecCfg := s.writeReconcileCfg(t, "reconcile-mail-sub.json", broker.MailSubscriber, "g1")
	s.runReconcileFail(t, mailSubRecCfg, "-init", "-start", "1", "-window", "5m")
}

func (s *eventMailRecoverySuite) testLostFinalDeliveryCaptureAndRedrive(t *testing.T) {
	ctx := t.Context()
	const firstEmail = "lost-final@example.test"
	inv1, evt1, seq1 := s.createAndPublish(t, firstEmail)

	initial := s.runReconcile(t, s.reconcileCfg, "-init", "-start", "1", "-window", "5m")
	if initial.Pending != 1 || initial.Captured != 0 || initial.EarliestDeadline == nil || initial.OpenRanges != 0 {
		t.Fatalf("unexpected initial grace scan: %+v", initial)
	}

	alerts := s.exhaustMailConsumer(t, seq1)
	check(t, alerts.Purge(ctx))
	expect(t, s.mailAdmin, `SELECT NOT EXISTS(TABLE app.inbox) AND NOT EXISTS(TABLE app.mail_deliveries) AND NOT EXISTS(TABLE app.inbox_quarantine)`)

	callsBefore := s.mailSrv.Calls()
	detected := s.runReconcile(t, s.reconcileCfg, "-window", "1ms")
	if detected.Captured != 1 || detected.Pending != 0 || detected.Advisories != 0 || !detected.AdvisoriesAvailable || detected.OpenRanges != 0 {
		t.Fatalf("unexpected lost-final capture report: %+v", detected)
	}
	repRaw, err := json.Marshal(detected)
	check(t, err)
	if bytes.Contains(repRaw, []byte(firstEmail)) {
		t.Fatal("reconcile report leaked recipient email")
	}
	var case1 string
	check(t, s.mailAdmin.QueryRow(ctx, `SELECT quarantine_id::text FROM app.inbox_quarantine
		WHERE logical_consumer=$1 AND stream_generation='g1' AND stream_sequence=$2 AND failure_code='missing'`,
		mailsub.LogicalConsumer, seq1).Scan(&case1))
	if s.mailSrv.Calls() != callsBefore {
		t.Fatalf("reconcile scan contacted mail provider (%d calls)", s.mailSrv.Calls()-callsBefore)
	}

	rep1, _, err := s.runRedrive(ctx, redrive.Approval{
		ID: uuid.NewV7().String(), Actor: "ops-mail", Consumer: mailsub.LogicalConsumer,
		CaseID: case1, Action: redrive.ActionRedrive, Reason: "recover lost final delivery", Budget: 1,
	})
	check(t, err)
	if rep1.State != redrive.StateResolvedRedriven || rep1.EventID != evt1 {
		t.Fatalf("unexpected redrive report for lost final delivery: %+v", rep1)
	}
	expect(t, s.mailAdmin, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
		AND (SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$2 AND status='pending' AND attempt_count=0 AND uncertain_since IS NULL)
		AND (SELECT count(*)=1 FROM app.river_job WHERE queue='mail' AND state='available')`, evt1, inv1)

	s.runMailWorkerUntil(t, `SELECT status='accepted' AND attempt_count=1 FROM app.mail_deliveries WHERE source_id=$1`, inv1)
	var del1 string
	check(t, s.mailAdmin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", inv1).Scan(&del1))
	if sent, ok := s.mailSrv.ByKey(del1); !ok || len(sent.To) != 1 || sent.To[0] != firstEmail || s.mailSrv.Calls() != callsBefore+1 {
		t.Fatalf("unexpected delivered email after redrive: ok=%v msg=%+v calls=%d", ok, sent, s.mailSrv.Calls())
	}

	repeatScan := s.runReconcile(t, s.reconcileCfg, "-window", "1ms")
	if repeatScan.Captured != 0 || repeatScan.Pending != 0 || repeatScan.ThroughSequence != seq1 || repeatScan.OpenRanges != 0 {
		t.Fatalf("unexpected repeat scan after recovery: %+v", repeatScan)
	}
	if _, _, err := s.runRedrive(ctx, redrive.Approval{
		ID: uuid.NewV7().String(), Actor: "ops-mail", Consumer: mailsub.LogicalConsumer,
		CaseID: case1, Action: redrive.ActionRedrive, Reason: "repeat redrive must fail", Budget: 1,
	}); err == nil {
		t.Fatal("second redrive on already resolved case succeeded")
	}
	if s.mailSrv.Calls() != callsBefore+1 {
		t.Fatalf("repeat scan/redrive caused extra email sends: %d", s.mailSrv.Calls()-callsBefore)
	}
}

func (s *eventMailRecoverySuite) testAdvisoryRaceAndUncertainDuplicateGuard(t *testing.T) {
	ctx := t.Context()
	const secondEmail = "race-advisory@example.test"
	inv2, evt2, seq2 := s.createAndPublish(t, secondEmail)
	_ = s.exhaustMailConsumer(t, seq2)

	var hasCursor bool
	check(t, s.mailAdmin.QueryRow(ctx, "SELECT EXISTS (SELECT FROM app.inbox_subscription WHERE logical_consumer=$1)", mailsub.LogicalConsumer).Scan(&hasCursor))
	var advisoryScan reconcile.Report
	if hasCursor {
		advisoryScan = s.runReconcile(t, s.reconcileCfg, "-window", "5m")
	} else {
		advisoryScan = s.runReconcile(t, s.reconcileCfg, "-init", "-start", "1", "-window", "5m")
	}
	if advisoryScan.Advisories != 1 || advisoryScan.Captured != 1 || advisoryScan.Pending != 0 {
		t.Fatalf("expected immediate advisory capture inside grace window: %+v", advisoryScan)
	}
	var case2 string
	check(t, s.mailAdmin.QueryRow(ctx, `SELECT quarantine_id::text FROM app.inbox_quarantine
		WHERE logical_consumer=$1 AND stream_generation='g1' AND stream_sequence=$2 AND failure_code='exhausted'`,
		mailsub.LogicalConsumer, seq2).Scan(&case2))

	recClient := connect(t, s.brokerSrv, broker.Recovery)
	invStream, err := recClient.JS.Stream(ctx, contract.Stream)
	check(t, err)
	raw2, err := invStream.GetMsg(ctx, seq2)
	check(t, err)
	deliv2 := inbox.Delivery{
		LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: seq2,
		Message: event.Message{Subject: raw2.Subject, Header: raw2.Header, Data: raw2.Data},
	}
	applyFn, err := mailsub.NewApply()
	check(t, err)

	startRace := make(chan struct{})
	var wg sync.WaitGroup
	var ordinaryErr, redriveErr error
	var raceReport redrive.Report
	wg.Go(func() {
		<-startRace
		ordinaryErr = inbox.Process(ctx, s.mailWorkerPool, deliv2, applyFn)
	})
	wg.Go(func() {
		<-startRace
		raceReport, _, redriveErr = s.runRedrive(ctx, redrive.Approval{
			ID: uuid.NewV7().String(), Actor: "ops-mail", Consumer: mailsub.LogicalConsumer,
			CaseID: case2, Action: redrive.ActionRedrive, Reason: "concurrent redrive vs ordinary delivery", Budget: 1,
		})
	})
	close(startRace)
	wg.Wait()
	if ordinaryErr != nil || redriveErr != nil || raceReport.State != redrive.StateResolvedRedriven {
		t.Fatalf("concurrent delivery vs redrive failed: ordinaryErr=%v redriveErr=%v report=%+v", ordinaryErr, redriveErr, raceReport)
	}
	expect(t, s.mailAdmin, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
		AND (SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$2 AND status='pending' AND attempt_count=0 AND uncertain_since IS NULL)
		AND (SELECT count(*)=1 FROM app.river_job WHERE queue='mail' AND args @> jsonb_build_object('delivery_id', (SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$2)))`,
		evt2, inv2)

	var del2 string
	check(t, s.mailAdmin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", inv2).Scan(&del2))
	_, err = s.mailAdmin.Exec(ctx, `UPDATE app.river_job SET max_attempts=1
		WHERE queue='mail' AND args @> jsonb_build_object('delivery_id', $1::text)`, del2)
	check(t, err)
	callsBeforeDrop := s.mailSrv.Calls()
	s.mailSrv.QueueFor(del2, mailtest.Action{DropAfterAccept: true})
	s.runMailWorkerUntil(t, `SELECT d.status='uncertain' AND d.attempt_count=1 AND d.uncertain_since IS NOT NULL
		AND j.state='discarded' AND j.attempt=1 FROM app.mail_deliveries d
		JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, del2)
	callsAfterUncertain := s.mailSrv.Calls()
	if sent, ok := s.mailSrv.ByKey(del2); !ok || len(sent.To) != 1 || sent.To[0] != secondEmail || callsAfterUncertain != callsBeforeDrop+1 {
		t.Fatalf("lost response should leave one accepted mail for invitation, calls=%d", callsAfterUncertain)
	}

	var origSendBy time.Time
	check(t, s.mailAdmin.QueryRow(ctx, "SELECT send_by FROM app.mail_deliveries WHERE delivery_id=$1", del2).Scan(&origSendBy))

	check(t, inbox.Process(ctx, s.mailWorkerPool, deliv2, applyFn))
	dupEvt2 := uuid.NewV7()
	dupMsg2, err := contract.EncodeCreated(dupEvt2.String(), inv2, time.Now().UTC().Add(time.Minute))
	check(t, err)
	check(t, inbox.Transact(ctx, s.mailWorkerPool, func(tx pgx.Tx) error {
		return inbox.CaptureTx(ctx, tx, inbox.Delivery{
			LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: 99, Message: dupMsg2, Final: true,
		}, inbox.Exhausted)
	}))
	var dupCase string
	check(t, s.mailAdmin.QueryRow(ctx, `SELECT quarantine_id::text FROM app.inbox_quarantine
		WHERE logical_consumer=$1 AND stream_generation='g1' AND stream_sequence=99`, mailsub.LogicalConsumer).Scan(&dupCase))
	dupRep, _, err := s.runRedrive(ctx, redrive.Approval{
		ID: uuid.NewV7().String(), Actor: "ops-mail", Consumer: mailsub.LogicalConsumer,
		CaseID: dupCase, Action: redrive.ActionRedrive, Reason: "redrive duplicate event while mail is uncertain", Budget: 1,
	})
	check(t, err)
	if dupRep.State != redrive.StateResolvedRedriven || dupRep.EventID != dupEvt2.String() {
		t.Fatalf("unexpected duplicate redrive report: %+v", dupRep)
	}
	expect(t, s.mailAdmin, `SELECT count(*)=1 FROM app.inbox WHERE event_id=$1`, dupEvt2.String())
	expect(t, s.mailAdmin, `SELECT count(*)=1 AND bool_and(delivery_id=$1 AND send_by=$2 AND status='uncertain'
		AND attempt_count=1 AND uncertain_since IS NOT NULL) FROM app.mail_deliveries WHERE source_id=$3`,
		del2, origSendBy, inv2)
	expect(t, s.mailAdmin, `SELECT count(*)=1 AND bool_and(state='discarded' AND attempt=1) FROM app.river_job WHERE queue='mail'
		AND args @> jsonb_build_object('delivery_id', $1::text)`, del2)
	if s.mailSrv.Calls() != callsAfterUncertain {
		t.Fatalf("replay or redrive resumed uncertain mail: calls=%d want %d", s.mailSrv.Calls(), callsAfterUncertain)
	}
}
