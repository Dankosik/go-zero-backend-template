//go:build integration

package integration_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/events/contract"
	mailsub "example.com/backend/examples/invitations/events/mail/subscriber"
	mailwkr "example.com/backend/examples/invitations/events/mail/worker"
	"example.com/backend/examples/invitations/events/producer"
	relayworker "example.com/backend/examples/invitations/events/worker"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/examples/invitations/rpc/mailserver"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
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

		mailSrv := startResendStub(t)
		resendClient := newResendClient(t, mailSrv.config("Invitations <no-reply@example.test>"))

		completeAndClean := func() {
			reg := jobs.NewRegistry()
			reg.SetStopBudget(mailworker.DefaultSoftStop, mailworker.DefaultDrain)
			jobs.Register(reg, mailenqueue.Queue, 1, &mailworker.Worker{
				Pool: pool, Sender: resendClient, SendTimeout: 2 * time.Second,
				PrepareTx: func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
					return mailworker.Ready("race@example.test", mailtemplate.Rendered{
						Subject: "Invitation", Text: "Hello", HTML: "<p>Hello</p>",
					}), nil
				},
			})
			done, errFn, stopRun := startBackground(t, ctx, func(runCtx context.Context) error {
				return jobs.Run(runCtx, pool, reg)
			})
			awaitSQLOrDone(t, ctx, admin, done, errFn, 15*time.Second, 25*time.Millisecond, `SELECT d.status='sent' AND j.state='completed'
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
		if mailSrv.callsTotal() != 1 {
			t.Fatalf("expected 1 provider call, got %d", mailSrv.callsTotal())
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

	t.Run("conflicting_delivery_rolls_back_redrive", func(t *testing.T) {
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
		var caseID uuid.UUID
		check(t, admin.QueryRow(ctx, "SELECT quarantine_id FROM app.inbox_quarantine WHERE stream_sequence=3").Scan(&caseID))

		err = inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, caseID, func(workCtx context.Context, workTx pgx.Tx, del inbox.Delivery) error {
				if _, matchErr := mailsub.Match(workCtx, workTx, del); matchErr != nil {
					return matchErr
				}
				return apply(workCtx, workTx, del)
			})
		})
		if !errors.Is(err, inbox.ErrConflict) {
			t.Fatalf("RedriveTx with conflicting delivery = %v, want inbox.ErrConflict", err)
		}
		expect(t, admin, `SELECT resolution_state='investigating' FROM app.inbox_quarantine WHERE quarantine_id=$1`, caseID)
	})
}

type eventMailRecoverySuite struct {
	cluster        *pgtest.Cluster
	brokerSrv      *broker.Server
	mailSrv        *resendStub
	invAdmin       *pgx.Conn
	mailAdmin      *pgx.Conn
	invAppPool     *pgxpool.Pool
	invWorkerPool  *pgxpool.Pool
	mailWorkerPool *pgxpool.Pool
	publisher      *jetstream.Client
	certDir        string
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

	mailSrv := startResendStub(t)
	resendClient := newResendClient(t, mailSrv.config("Invitations <no-reply@example.test>"))
	enqueueEvent := openProducer(t, invAppPool, producer.Attach)

	return &eventMailRecoverySuite{
		cluster:        cluster,
		brokerSrv:      brokerSrv,
		mailSrv:        mailSrv,
		invAdmin:       invAdmin,
		mailAdmin:      mailAdmin,
		invAppPool:     invAppPool,
		invWorkerPool:  invWorkerPool,
		mailWorkerPool: mailWorkerPool,
		publisher:      connect(t, brokerSrv, broker.Publisher),
		certDir:        certDir,
		sourceClient:   invmailv1.NewInvitationsMailServiceClient(workerConn),
		resendClient:   resendClient,
		enqueueEvent:   enqueueEvent,
		teamID:         uuid.NewV7().String(),
		creatorID:      uuid.NewV7().String(),
	}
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
		return relayworker.Relay().RunWithPublisher(runCtx, s.invWorkerPool, s.publisher.Publish)
	})
	awaitSQLOrDone(t, ctx, s.invAdmin, done, errFn, 15*time.Second, 25*time.Millisecond, `SELECT state='completed'
		AND (metadata->'publication'->>'sequence')::bigint > 0 FROM app.river_job WHERE args->>'event_id'=$1`, eventID)
	check(t, stopRun())
	var seq uint64
	check(t, s.invAdmin.QueryRow(ctx, `SELECT (metadata->'publication'->>'sequence')::bigint
		FROM app.river_job WHERE args->>'event_id'=$1`, eventID).Scan(&seq))
	return invID, eventID, seq
}

func (s *eventMailRecoverySuite) runMailWorkerUntil(t *testing.T, cond string, args ...any) {
	t.Helper()
	done, errFn, stopRun := startBackground(t, t.Context(), func(runCtx context.Context) error {
		return mailwkr.Run(runCtx, s.mailWorkerPool, s.resendClient, s.sourceClient, 1, 1500*time.Millisecond, 2*time.Second)
	})
	awaitSQLOrDone(t, t.Context(), s.mailAdmin, done, errFn, 15*time.Second, 25*time.Millisecond, cond, args...)
	check(t, stopRun())
}

func TestEventMailQuarantineRedrive(t *testing.T) {
	s := newEventMailRecoverySuite(t)
	ctx := t.Context()
	applyFn, err := mailsub.NewApply()
	check(t, err)

	recClient := connect(t, s.brokerSrv, broker.Recovery)
	invStream, err := recClient.JS.Stream(ctx, contract.Stream)
	check(t, err)

	t.Run("quarantine_redrive_delivers_once_and_refuses_repeat", func(t *testing.T) {
		const firstEmail = "lost-final@example.test"
		inv1, evt1, seq1 := s.createAndPublish(t, firstEmail)
		raw1, err := invStream.GetMsg(ctx, seq1)
		check(t, err)
		d1 := inbox.Delivery{
			LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: seq1,
			Message: event.Message{Subject: raw1.Subject, Header: raw1.Header, Data: raw1.Data}, Final: true,
		}
		check(t, inbox.Transact(ctx, s.mailWorkerPool, func(tx pgx.Tx) error {
			return inbox.CaptureTx(ctx, tx, d1, inbox.Missing)
		}))
		var case1 uuid.UUID
		check(t, s.mailAdmin.QueryRow(ctx, `SELECT quarantine_id FROM app.inbox_quarantine
			WHERE logical_consumer=$1 AND stream_generation='g1' AND stream_sequence=$2`,
			mailsub.LogicalConsumer, seq1).Scan(&case1))

		callsBefore := s.mailSrv.callsTotal()
		check(t, inbox.Transact(ctx, s.mailWorkerPool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, case1, func(ctx context.Context, tx pgx.Tx, d inbox.Delivery) error {
				if _, err := mailsub.Match(ctx, tx, d); err != nil {
					return err
				}
				return applyFn(ctx, tx, d)
			})
		}))
		expect(t, s.mailAdmin, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
			AND (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine WHERE quarantine_id=$2)
			AND (SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$3 AND status='pending' AND attempt_count=0)
			AND (SELECT count(*)=1 FROM app.river_job WHERE queue='mail' AND state='available')`, evt1, case1, inv1)

		s.runMailWorkerUntil(t, `SELECT status='sent' AND attempt_count=1 FROM app.mail_deliveries WHERE source_id=$1`, inv1)
		var del1 string
		check(t, s.mailAdmin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", inv1).Scan(&del1))
		if sent, ok := s.mailSrv.byKey(del1); !ok || len(sent.To) != 1 || sent.To[0] != firstEmail || s.mailSrv.callsTotal() != callsBefore+1 {
			t.Fatalf("unexpected delivered email after redrive: ok=%v msg=%+v calls=%d", ok, sent, s.mailSrv.callsTotal())
		}

		err = inbox.Transact(ctx, s.mailWorkerPool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, case1, applyFn)
		})
		if !errors.Is(err, inbox.ErrQuarantineClosed) {
			t.Fatalf("second RedriveTx = %v, want ErrQuarantineClosed", err)
		}
		if s.mailSrv.callsTotal() != callsBefore+1 {
			t.Fatalf("repeat redrive caused extra email sends: %d", s.mailSrv.callsTotal()-callsBefore)
		}
	})

	t.Run("concurrent_delivery_vs_redrive_and_duplicate_guard", func(t *testing.T) {
		const secondEmail = "race-advisory@example.test"
		inv2, evt2, seq2 := s.createAndPublish(t, secondEmail)
		raw2, err := invStream.GetMsg(ctx, seq2)
		check(t, err)
		deliv2 := inbox.Delivery{
			LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: seq2,
			Message: event.Message{Subject: raw2.Subject, Header: raw2.Header, Data: raw2.Data}, Final: true,
		}
		check(t, inbox.Transact(ctx, s.mailWorkerPool, func(tx pgx.Tx) error {
			return inbox.CaptureTx(ctx, tx, deliv2, inbox.Exhausted)
		}))
		var case2 uuid.UUID
		check(t, s.mailAdmin.QueryRow(ctx, `SELECT quarantine_id FROM app.inbox_quarantine
			WHERE logical_consumer=$1 AND stream_generation='g1' AND stream_sequence=$2`,
			mailsub.LogicalConsumer, seq2).Scan(&case2))

		startRace := make(chan struct{})
		var wg sync.WaitGroup
		var ordinaryErr, redriveErr error
		wg.Go(func() {
			<-startRace
			ordinaryErr = inbox.Process(ctx, s.mailWorkerPool, deliv2, applyFn)
		})
		wg.Go(func() {
			<-startRace
			redriveErr = inbox.Transact(ctx, s.mailWorkerPool, func(tx pgx.Tx) error {
				return inbox.RedriveTx(ctx, tx, case2, applyFn)
			})
		})
		close(startRace)
		wg.Wait()
		if ordinaryErr != nil || redriveErr != nil {
			t.Fatalf("concurrent delivery vs redrive failed: ordinaryErr=%v redriveErr=%v", ordinaryErr, redriveErr)
		}
		expect(t, s.mailAdmin, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
			AND (SELECT resolution_state='resolved_redriven' FROM app.inbox_quarantine WHERE quarantine_id=$2)
			AND (SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$3 AND status='pending' AND attempt_count=0)
			AND (SELECT count(*)=1 FROM app.river_job WHERE queue='mail' AND args @> jsonb_build_object('delivery_id', (SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$3)))`,
			evt2, case2, inv2)

		var del2 string
		check(t, s.mailAdmin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", inv2).Scan(&del2))
		_, err = s.mailAdmin.Exec(ctx, `UPDATE app.river_job SET max_attempts=1
			WHERE queue='mail' AND args @> jsonb_build_object('delivery_id', $1::text)`, del2)
		check(t, err)
		callsBeforeDrop := s.mailSrv.callsTotal()
		s.mailSrv.queue(del2, stubMailAction{dropAfterAccept: true})
		s.runMailWorkerUntil(t, `SELECT d.status='pending' AND d.attempt_count=1 AND d.last_error_code='mail_retryable'
			AND j.state='discarded' AND j.attempt=1 FROM app.mail_deliveries d
			JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
			WHERE d.delivery_id=$1`, del2)
		callsAfterDrop := s.mailSrv.callsTotal()
		if sent, ok := s.mailSrv.byKey(del2); !ok || len(sent.To) != 1 || sent.To[0] != secondEmail || callsAfterDrop != callsBeforeDrop+1 {
			t.Fatalf("lost response should leave one accepted mail for invitation, calls=%d", callsAfterDrop)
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
		var dupCase uuid.UUID
		check(t, s.mailAdmin.QueryRow(ctx, `SELECT quarantine_id FROM app.inbox_quarantine
			WHERE logical_consumer=$1 AND stream_generation='g1' AND stream_sequence=99`, mailsub.LogicalConsumer).Scan(&dupCase))
		check(t, inbox.Transact(ctx, s.mailWorkerPool, func(tx pgx.Tx) error {
			return inbox.RedriveTx(ctx, tx, dupCase, applyFn)
		}))
		expect(t, s.mailAdmin, `SELECT count(*)=1 FROM app.inbox WHERE event_id=$1`, dupEvt2.String())
		expect(t, s.mailAdmin, `SELECT count(*)=1 AND bool_and(delivery_id=$1 AND send_by=$2 AND status='pending'
			AND attempt_count=1 AND last_error_code='mail_retryable') FROM app.mail_deliveries WHERE source_id=$3`,
			del2, origSendBy, inv2)
		expect(t, s.mailAdmin, `SELECT count(*)=1 AND bool_and(state='discarded' AND attempt=1) FROM app.river_job WHERE queue='mail'
			AND args @> jsonb_build_object('delivery_id', $1::text)`, del2)
		if s.mailSrv.callsTotal() != callsAfterDrop {
			t.Fatalf("replay or redrive resumed mail: calls=%d want %d", s.mailSrv.callsTotal(), callsAfterDrop)
		}
	})
}
