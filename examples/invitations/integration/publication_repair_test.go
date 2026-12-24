//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/invitations/events/contract"
	mailsub "example.com/backend/examples/invitations/events/mail/subscriber"
	mailwkr "example.com/backend/examples/invitations/events/mail/worker"
	"example.com/backend/examples/invitations/events/producer"
	eventsrepair "example.com/backend/examples/invitations/events/repair"
	relayworker "example.com/backend/examples/invitations/events/worker"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/examples/invitations/rpc/mailserver"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/jetstream"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/outbox/record"
	outboxrepair "example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/recovery"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestInvitationsPublicationRepair(t *testing.T) {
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

	invAppPool, err := postgres.NewPool(ctx, "invitations", cluster.Config("invitations_app"))
	check(t, err)
	defer invAppPool.Close()
	invWorkerPool, err := postgres.NewWorkerPool(ctx, "invitations", cluster.Config("invitations_worker"))
	check(t, err)
	defer invWorkerPool.Close()
	mailWorkerPool, err := postgres.NewWorkerPool(ctx, "mail", cluster.Config("mail_worker"))
	check(t, err)
	defer mailWorkerPool.Close()

	_, err = invAppPool.Exec(ctx, "SELECT 1 FROM app.publication_repair LIMIT 0")
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != "42501" {
		t.Fatalf("invitations_app reading app.publication_repair = %v, want 42501", err)
	}
	check(t, eventsrepair.CheckAccess(ctx, invWorkerPool))

	brokerSrv := broker.StartInvitations(t)
	publisher := connect(t, brokerSrv, broker.Publisher)
	provisioner := connect(t, brokerSrv, broker.Provisioner)

	workDir := t.TempDir()
	check(t, mtls.WriteServer(workDir, "invitations-mail.test", time.Now(), "mail-worker.test"))
	rpcAddr := freeAddress(t)
	sourceBin := filepath.Join(workDir, "mail-source")
	repairBin := filepath.Join(workDir, "publication-repair")
	for _, b := range []struct{ out, pkg string }{
		{sourceBin, "../events/cmd/mail-source"},
		{repairBin, "../events/cmd/publication-repair"},
	} {
		build := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-o", b.out, b.pkg)
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", b.pkg, err, out)
		}
	}

	sourceCfgRaw, err := json.Marshal(mailserver.Config{
		Postgres: cluster.Config("invitations_app"),
		RPC: mailserver.ServerConfig{
			Server: local.Server{ListenOn: rpcAddr, TimeoutMillis: 2000, MaxBytes: 64 << 10, MaxConcurrent: 8, ShutdownWaitMillis: 5000},
			TLS: peer.TLS{
				CAFile:   filepath.Join(workDir, "ca.pem"),
				CertFile: filepath.Join(workDir, "server.pem"),
				KeyFile:  filepath.Join(workDir, "server.key"),
			},
			AllowedPeers: []string{"mail-worker.test"},
		},
	})
	check(t, err)
	sourceCfgPath := filepath.Join(workDir, "mail-source.yaml")
	check(t, os.WriteFile(sourceCfgPath, sourceCfgRaw, 0o600))
	rpcProc := &childProc{cmd: exec.Command(sourceBin, "-f", sourceCfgPath)}
	rpcProc.cmd.Stdout, rpcProc.cmd.Stderr = &rpcProc.logs, &rpcProc.logs
	check(t, rpcProc.cmd.Start())
	t.Cleanup(func() { rpcProc.stop(t) })

	workerConn, err := rpcclient.ConnectWorkerTLS("invitations", 64<<10,
		rpcclient.Target{Target: rpcAddr, TimeoutMillis: 1500},
		peer.TLS{
			CAFile:   filepath.Join(workDir, "ca.pem"),
			CertFile: filepath.Join(workDir, "mail-worker.test.pem"),
			KeyFile:  filepath.Join(workDir, "mail-worker.test.key"),
		},
		"invitations-mail.test",
	)
	check(t, err)
	defer workerConn.Close()
	awaitCond(t, ctx, "mail RPC ready", func() bool { return rpcclient.Ready(ctx, workerConn) })
	sourceClient := invmailv1.NewInvitationsMailServiceClient(workerConn)

	mailSrv := mailtest.Start(t)
	resendClient, err := resend.New(mailSrv.Config("Invitations <no-reply@example.test>"))
	check(t, err)

	enqueueEvent, err := producer.New()
	check(t, err)
	teamID := uuid.Must(uuid.NewV7()).String()
	creatorID := uuid.Must(uuid.NewV7()).String()

	type savedObligation struct {
		invID   string
		eventID string
		jobID   int64
		pub     outbox.PublishEventV1
	}
	saveObligation := func(t *testing.T, email string) savedObligation {
		t.Helper()
		invID := uuid.Must(uuid.NewV7()).String()
		check(t, pgx.BeginFunc(ctx, invAppPool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO app.invitations (team_id, id, created_by, email) VALUES ($1,$2,$3,$4)`,
				teamID, invID, creatorID, email); err != nil {
				return err
			}
			return enqueueEvent(ctx, tx, invID)
		}))
		var ob savedObligation
		ob.invID = invID
		check(t, invAdmin.QueryRow(ctx, `SELECT id, args->>'event_id', args FROM app.river_job
			WHERE queue='publish' AND args#>>'{immutable_attributes,ce-subject,0}'=$1`, invID).Scan(&ob.jobID, &ob.eventID, &ob.pub))
		_, err := invAdmin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE id=$1", ob.jobID)
		check(t, err)
		return ob
	}

	exhaustRelay := func(t *testing.T, ob savedObligation, publish func(context.Context, string, *nats.Msg) (*js.PubAck, error)) {
		t.Helper()
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- relayworker.Run(runCtx, invWorkerPool, publish) }()
		awaitSQL(t, ctx, invAdmin, `SELECT state='discarded' AND attempt=1 AND finalized_at IS NOT NULL FROM app.river_job WHERE id=$1`, ob.jobID)
		stop()
		check(t, <-done)
	}

	writeRepairConfig := func(t *testing.T, name, role, operator, approvalPath string) string {
		t.Helper()
		raw, err := json.Marshal(eventsrepair.Config{
			Postgres:     cluster.Config("invitations_worker"),
			JetStream:    brokerSrv.Config(role),
			Operator:     operator,
			ApprovalFile: approvalPath,
		})
		check(t, err)
		p := filepath.Join(workDir, name)
		check(t, os.WriteFile(p, raw, 0o600))
		return p
	}
	approvalPath := filepath.Join(workDir, "approval.json")
	cfgPath := writeRepairConfig(t, "repair.json", broker.Recovery, "ops-invitations", approvalPath)
	t.Run("explicit_config_required", func(t *testing.T) {
		cmd := exec.CommandContext(ctx, repairBin)
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		if err := cmd.Run(); err == nil || stdout.Len() != 0 || strings.TrimSpace(stderr.String()) != recovery.ErrUsage.Error() {
			t.Fatalf("missing -f: err=%v stdout=%q stderr=%q", err, stdout.String(), stderr.String())
		}
	})

	invokeRepair := func(t *testing.T, cfgFile string, a eventsrepair.Approval, wantErr string) eventsrepair.Report {
		t.Helper()
		raw, err := json.Marshal(a)
		check(t, err)
		check(t, os.WriteFile(approvalPath, raw, 0o600))
		cmd := exec.CommandContext(ctx, repairBin, "-f", cfgFile)
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		err = cmd.Run()
		if wantErr != "" {
			if err == nil {
				t.Fatalf("publication-repair(%s) succeeded unexpectedly: stdout=%s", a.Action, stdout.String())
			}
			if stdout.Len() != 0 {
				t.Fatalf("failed publication-repair wrote stdout: %q", stdout.String())
			}
			if strings.TrimSpace(stderr.String()) != wantErr {
				t.Fatalf("publication-repair(%s) stderr = %q, want %q", a.Action, stderr.String(), wantErr)
			}
			if strings.Contains(stderr.String(), a.EventID) {
				t.Fatalf("stderr exposed event_id: %q", stderr.String())
			}
			return eventsrepair.Report{}
		}
		if err != nil {
			t.Fatalf("publication-repair(%s) failed: %v\nstderr: %s", a.Action, err, stderr.String())
		}
		var rep eventsrepair.Report
		check(t, json.Unmarshal(stdout.Bytes(), &rep))
		var fields map[string]json.RawMessage
		check(t, json.Unmarshal(stdout.Bytes(), &fields))
		if fields["eligible_for_retry"] == nil || fields["stream_created_at"] == nil {
			t.Fatalf("missing repair decision or stream creation time in %s", stdout.String())
		}
		return rep
	}

	const acceptedEmail = "lost-puback@example.test"
	acceptedOb := saveObligation(t, acceptedEmail)
	exhaustRelay(t, acceptedOb, func(work context.Context, dst string, m *nats.Msg) (*js.PubAck, error) {
		ack, err := publisher.Publish(work, dst, m)
		if err != nil {
			return nil, err
		}
		if ack.Sequence != 1 {
			t.Errorf("expected sequence 1 for lost-puback test, got %d", ack.Sequence)
		}
		return nil, jetstream.ErrUnconfirmed
	})

	const missingEmail = "never-published@example.test"
	missingOb := saveObligation(t, missingEmail)
	exhaustRelay(t, missingOb, func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
		return nil, jetstream.ErrUnavailable
	})

	denied := eventsrepair.Approval{
		ID: uuid.Must(uuid.NewV7()).String(), JobID: missingOb.jobID, EventID: missingOb.eventID,
		State: "discarded", Attempt: 1, Actor: "intruder", Action: eventsrepair.ActionInspect, Reason: "unauthorized actor",
	}
	invokeRepair(t, cfgPath, denied, recovery.ErrApproval.Error())

	unauthNatsCfg := writeRepairConfig(t, "repair-unauth-nats.json", broker.Publisher, "ops-invitations", approvalPath)
	validInspectMissing := eventsrepair.Approval{
		ID: uuid.Must(uuid.NewV7()).String(), JobID: missingOb.jobID, EventID: missingOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "diagnose exhausted relay",
	}
	invokeRepair(t, unauthNatsCfg, validInspectMissing, outboxrepair.ErrHistory.Error())

	var savedBinding []byte
	check(t, invAdmin.QueryRow(ctx, "SELECT binding FROM app.outbox_publication WHERE job_id=$1", missingOb.jobID).Scan(&savedBinding))
	_, err = invAdmin.Exec(ctx, "UPDATE app.outbox_publication SET binding=$1 WHERE job_id=$2", make([]byte, 32), missingOb.jobID)
	check(t, err)
	invokeRepair(t, cfgPath, validInspectMissing, outboxrepair.ErrIneligible.Error())
	_, err = invAdmin.Exec(ctx, "UPDATE app.outbox_publication SET binding=$1 WHERE job_id=$2", savedBinding, missingOb.jobID)
	check(t, err)

	_, err = invAdmin.Exec(ctx, "REVOKE INSERT ON app.publication_repair FROM invitations_worker")
	check(t, err)
	invokeRepair(t, cfgPath, validInspectMissing, eventsrepair.ErrAccess.Error())
	_, err = invAdmin.Exec(ctx, "GRANT INSERT ON app.publication_repair TO invitations_worker")
	check(t, err)

	_, err = invAdmin.Exec(ctx, "REVOKE UPDATE (metadata) ON app.river_job FROM invitations_worker")
	check(t, err)
	invokeRepair(t, cfgPath, validInspectMissing, eventsrepair.ErrAccess.Error())
	_, err = invAdmin.Exec(ctx, "GRANT UPDATE (metadata) ON app.river_job TO invitations_worker")
	check(t, err)

	repAcceptedInspect := invokeRepair(t, cfgPath, eventsrepair.Approval{
		ID: uuid.Must(uuid.NewV7()).String(), JobID: acceptedOb.jobID, EventID: acceptedOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "check lost puback",
	}, "")
	if repAcceptedInspect.AcceptedSeq != 1 || repAcceptedInspect.EligibleForRetry || !repAcceptedInspect.HistoryComplete ||
		repAcceptedInspect.NextAction != eventsrepair.NextDisposeAndReconcile {
		t.Fatalf("unexpected lost-puback inspect report: %+v", repAcceptedInspect)
	}
	diag := pgtest.DiagnosticReader(t, invAdmin, "outbox_invitations.sql")
	for _, query := range []string{
		"SELECT reason FROM app.publication_repair",
		"SELECT dependent_outcome FROM app.publication_repair",
		"SELECT errors FROM app.river_job",
		"SELECT args FROM app.river_job",
	} {
		_, err := diag.Exec(ctx, query)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != "42501" {
			t.Fatalf("diagnostic access to %q = %v, want 42501", query, err)
		}
	}
	expect(t, diag, `SELECT job_state='discarded' AND attempt=1 FROM diagnostics.outbox_invitations
		WHERE job_id=$1 AND event_id=$2`, acceptedOb.jobID, acceptedOb.eventID)
	invokeRepair(t, cfgPath, eventsrepair.Approval{
		ID: uuid.Must(uuid.NewV7()).String(), JobID: acceptedOb.jobID, EventID: acceptedOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
		Reason: "must refuse already accepted", DependentOutcome: "mail subscriber pending",
	}, outboxrepair.ErrIneligible.Error())
	repAcceptedDispose := invokeRepair(t, cfgPath, eventsrepair.Approval{
		ID: uuid.Must(uuid.NewV7()).String(), JobID: acceptedOb.jobID, EventID: acceptedOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionDispose,
		Reason: "broker already holds sequence 1", DependentOutcome: "mail subscriber owns sequence 1",
	}, "")
	if repAcceptedDispose.NextAction != eventsrepair.NextDisposed || repAcceptedDispose.AcceptedSeq != 1 {
		t.Fatalf("unexpected dispose report: %+v", repAcceptedDispose)
	}
	expect(t, diag, `SELECT count(*)=1 AND bool_and(job_id=$1 AND event_id=$2)
		FROM diagnostics.outbox_invitations`, missingOb.jobID, missingOb.eventID)
	invokeRepair(t, cfgPath, eventsrepair.Approval{
		ID: uuid.Must(uuid.NewV7()).String(), JobID: acceptedOb.jobID, EventID: acceptedOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionDispose,
		Reason: "duplicate dispose", DependentOutcome: "already disposed",
	}, outboxrepair.ErrIneligible.Error())

	repMissingInspect := invokeRepair(t, cfgPath, validInspectMissing, "")
	if repMissingInspect.AcceptedSeq != 0 || !repMissingInspect.HistoryComplete || !repMissingInspect.EligibleForRetry ||
		repMissingInspect.NextAction != eventsrepair.NextRetryOrDispose {
		t.Fatalf("unexpected missing inspect report: %+v", repMissingInspect)
	}

	recClient := connect(t, brokerSrv, broker.Recovery)
	missingEvidence, err := outboxrepair.Inspect(ctx, recClient.JS, missingOb.pub)
	check(t, err)
	var streamCreated time.Time
	if !repMissingInspect.StreamCreatedAt.Equal(missingEvidence.Created) {
		t.Fatalf("reported creation time = %v, want %v", repMissingInspect.StreamCreatedAt, missingEvidence.Created)
	}
	check(t, invAdmin.QueryRow(ctx, "SELECT stream_created_at FROM app.publication_repair WHERE approval_id=$1", validInspectMissing.ID).Scan(&streamCreated))
	if !streamCreated.Equal(missingEvidence.Created.Truncate(time.Microsecond)) {
		t.Fatalf("journal creation time = %v, want %v", streamCreated, missingEvidence.Created)
	}
	interruptedConn, err := pgx.Connect(ctx, cluster.DSN("invitations_worker"))
	check(t, err)
	interruptedTx, err := interruptedConn.Begin(ctx)
	check(t, err)
	_, err = eventsrepair.Record(ctx, interruptedTx, eventsrepair.Approval{
		ID: uuid.Must(uuid.NewV7()).String(), JobID: missingOb.jobID, EventID: missingOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
		Reason: "interrupted before commit", DependentOutcome: "mail subscriber pending",
	}, missingEvidence)
	check(t, err)
	check(t, interruptedConn.Close(ctx))
	expect(t, invAdmin, `SELECT state='discarded' AND NOT EXISTS (SELECT FROM app.publication_repair WHERE job_id=$1 AND action='retry')
		FROM app.river_job WHERE id=$1`, missingOb.jobID)

	retryApproval := eventsrepair.Approval{
		ID: uuid.Must(uuid.NewV7()).String(), JobID: missingOb.jobID, EventID: missingOb.eventID,
		State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
		Reason: "verified absent from intact stream", DependentOutcome: "mail subscriber idle and duplicate-safe",
	}
	repRetry := invokeRepair(t, cfgPath, retryApproval, "")
	if repRetry.NextAction != eventsrepair.NextMonitorRelay || repRetry.EligibleForRetry || !repRetry.HistoryComplete || repRetry.AcceptedSeq != 0 {
		t.Fatalf("unexpected retry report: %+v", repRetry)
	}
	expect(t, invAdmin, `SELECT state='available' AND attempt=1 AND EXISTS (SELECT FROM app.publication_repair
		WHERE job_id=$1 AND approval_id=$2 AND action='retry') FROM app.river_job WHERE id=$1`, retryApproval.JobID, retryApproval.ID)
	invokeRepair(t, cfgPath, retryApproval, outboxrepair.ErrIneligible.Error())

	relayCtx, stopRelay := context.WithCancel(ctx)
	relayDone := make(chan error, 1)
	go func() { relayDone <- relayworker.Run(relayCtx, invWorkerPool, publisher.Publish) }()
	awaitSQL(t, ctx, invAdmin, `SELECT state='completed' AND attempt=2 AND (metadata->'publication'->>'sequence')::bigint=2
		FROM app.river_job WHERE id=$1`, missingOb.jobID)
	stopRelay()
	check(t, <-relayDone)
	expect(t, diag, "SELECT NOT EXISTS (SELECT FROM diagnostics.outbox_invitations)")

	mailRunner := runner.Subscriber{
		Owner:       "mail",
		ServiceName: "mail-subscriber",
		Stream:      contract.Stream,
		Subject:     contract.Created.Subject,
		CheckAccess: mailsub.CheckAccess,
		Apply:       func(string) (inbox.Apply, error) { return mailsub.NewApply() },
	}
	subCtx, stopSub := context.WithCancel(ctx)
	subDone := make(chan error, 1)
	go func() {
		subDone <- mailRunner.Run(subCtx, runner.Config{
			Postgres:        cluster.Config("mail_worker"),
			JetStream:       brokerSrv.Config(broker.MailSubscriber),
			LogicalConsumer: mailsub.LogicalConsumer,
			Durable:         mailsub.DefaultDurable,
			Generation:      "g1",
		})
	}()
	awaitSQL(t, ctx, mailAdmin, `SELECT count(*)=2 FROM app.mail_deliveries WHERE source_id IN ($1,$2)`, acceptedOb.invID, missingOb.invID)
	stopSub()
	check(t, <-subDone)
	mailDiag := pgtest.DiagnosticReader(t, mailAdmin, "inbox_diagnostics.sql", "mail_backlog.sql")
	expect(t, mailDiag, `SELECT count(*)=2 FROM diagnostics.inbox_receipts
		WHERE logical_consumer=$1 AND stream_generation='g1' AND stream='INVITATIONS'
		AND ((event_id=$2 AND stream_sequence=1) OR (event_id=$3 AND stream_sequence=2))`,
		mailsub.LogicalConsumer, acceptedOb.eventID, missingOb.eventID)
	expect(t, mailDiag, `SELECT count(*)=2 FROM diagnostics.mail_backlog
		WHERE source_id IN ($1,$2) AND status='pending'`, acceptedOb.invID, missingOb.invID)

	mailCtx, stopMail := context.WithCancel(ctx)
	mailDone := make(chan error, 1)
	go func() {
		mailDone <- mailwkr.Run(mailCtx, mailWorkerPool, resendClient, sourceClient, 2, 1500*time.Millisecond, 2*time.Second)
	}()
	awaitSQL(t, ctx, mailAdmin, `SELECT count(*)=2 FROM app.mail_deliveries WHERE source_id IN ($1,$2) AND status='accepted' AND attempt_count=1`,
		acceptedOb.invID, missingOb.invID)
	stopMail()
	check(t, <-mailDone)
	expect(t, mailDiag, "SELECT NOT EXISTS (SELECT FROM diagnostics.mail_backlog)")
	if mailSrv.Calls() != 2 {
		t.Fatalf("expected exactly 2 delivered emails (1 accepted + 1 repaired), got %d", mailSrv.Calls())
	}

	t.Run("concurrent_stream_growth_refuses_inspection", func(t *testing.T) {
		growOb := saveObligation(t, "grow@example.test")
		exhaustRelay(t, growOb, func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
			return nil, jetstream.ErrUnavailable
		})
		grew := false
		tracedJS, err := js.New(recClient.Conn, js.WithClientTrace(&js.ClientTrace{
			RequestSent: func(subject string, _ []byte) {
				if grew || subject != "$JS.API.STREAM.MSG.GET.INVITATIONS" {
					return
				}
				grew = true
				extraMsg, err := producer.Created(uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String(), time.Now().UTC())
				check(t, err)
				_, err = publisher.Publish(ctx, contract.Stream, &nats.Msg{
					Subject: extraMsg.Subject, Header: extraMsg.Header, Data: extraMsg.Data,
				})
				check(t, err)
			},
		}))
		check(t, err)
		if _, err := outboxrepair.Inspect(ctx, tracedJS, growOb.pub); !grew || !errors.Is(err, outboxrepair.ErrHistory) {
			t.Fatalf("Inspect during concurrent stream growth: grew=%v err=%v, want ErrHistory", grew, err)
		}
		expect(t, invAdmin, `SELECT state='discarded' FROM app.river_job WHERE id=$1`, growOb.jobID)
	})

	t.Run("confirmed_metadata_blocks_retry", func(t *testing.T) {
		confirmedOb := saveObligation(t, "confirmed-meta@example.test")
		_, err := invAdmin.Exec(ctx, `UPDATE app.river_job
			SET state='discarded', attempt=1, attempted_at=now(), finalized_at=now(),
				metadata='{"publication":{"stream":"INVITATIONS","sequence":99,"duplicate":false}}'
			WHERE id=$1`, confirmedOb.jobID)
		check(t, err)
		rep := invokeRepair(t, cfgPath, eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: confirmedOb.jobID, EventID: confirmedOb.eventID,
			State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "inspect confirmed metadata",
		}, "")
		if !rep.ConfirmedMetadata || rep.EligibleForRetry || rep.NextAction != eventsrepair.NextDisposeAndReconcile {
			t.Fatalf("unexpected confirmed metadata inspect report: %+v", rep)
		}
		invokeRepair(t, cfgPath, eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: confirmedOb.jobID, EventID: confirmedOb.eventID,
			State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
			Reason: "must refuse confirmed metadata", DependentOutcome: "unknown",
		}, outboxrepair.ErrIneligible.Error())
	})

	t.Run("incomplete_history_purged_prefix_and_recreated_stream", func(t *testing.T) {
		purgeOb := saveObligation(t, "purged-history@example.test")
		exhaustRelay(t, purgeOb, func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
			return nil, jetstream.ErrUnavailable
		})

		adminStream, err := provisioner.JS.Stream(ctx, contract.Stream)
		check(t, err)
		check(t, adminStream.Purge(ctx, js.WithPurgeKeep(1)))

		prefixRep := invokeRepair(t, cfgPath, eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: purgeOb.jobID, EventID: purgeOb.eventID,
			State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "inspect after prefix purge",
		}, "")
		if prefixRep.FirstSeq <= 1 || prefixRep.AcceptedSeq != 0 || prefixRep.HistoryComplete ||
			prefixRep.EligibleForRetry || prefixRep.NextAction != eventsrepair.NextEscalateIncompleteHistory {
			t.Fatalf("unexpected prefix-purged inspect report: %+v", prefixRep)
		}
		invokeRepair(t, cfgPath, eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: purgeOb.jobID, EventID: purgeOb.eventID,
			State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
			Reason: "must refuse retry on incomplete history", DependentOutcome: "unverified",
		}, outboxrepair.ErrHistory.Error())

		check(t, adminStream.Purge(ctx))
		emptyPurgeRep := invokeRepair(t, cfgPath, eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: purgeOb.jobID, EventID: purgeOb.eventID,
			State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "inspect after full purge",
		}, "")
		if emptyPurgeRep.FirstSeq <= emptyPurgeRep.LastSeq || emptyPurgeRep.HistoryComplete ||
			emptyPurgeRep.EligibleForRetry || emptyPurgeRep.NextAction != eventsrepair.NextEscalateIncompleteHistory {
			t.Fatalf("unexpected full-purged inspect report: %+v", emptyPurgeRep)
		}
		invokeRepair(t, cfgPath, eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: purgeOb.jobID, EventID: purgeOb.eventID,
			State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
			Reason: "must refuse retry after full purge", DependentOutcome: "unverified",
		}, outboxrepair.ErrHistory.Error())
		expect(t, invAdmin, `SELECT state='discarded' AND NOT EXISTS (SELECT FROM app.publication_repair WHERE job_id=$1 AND action='retry')
			FROM app.river_job WHERE id=$1`, purgeOb.jobID)
		dispRep := invokeRepair(t, cfgPath, eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: purgeOb.jobID, EventID: purgeOb.eventID,
			State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionDispose,
			Reason: "escalated and verified via mail archive", DependentOutcome: "manual investigation closed",
		}, "")
		if dispRep.NextAction != eventsrepair.NextDisposed || dispRep.HistoryComplete {
			t.Fatalf("unexpected dispose after incomplete history: %+v", dispRep)
		}

		recreatedOb := saveObligation(t, "recreated-stream@example.test")
		exhaustRelay(t, recreatedOb, func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
			return nil, jetstream.ErrUnavailable
		})
		rescuedOb := saveObligation(t, "rescued-recreated@example.test")
		softStoppedOb := saveObligation(t, "soft-stopped-recreated@example.test")
		neverAttemptedOb := saveObligation(t, "never-attempted-recreated@example.test")
		streamCfg := adminStream.CachedInfo().Config
		check(t, provisioner.JS.DeleteStream(ctx, contract.Stream))
		time.Sleep(25 * time.Millisecond)
		_, err = provisioner.JS.CreateStream(ctx, streamCfg)
		check(t, err)

		recreatedRep := invokeRepair(t, cfgPath, eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: recreatedOb.jobID, EventID: recreatedOb.eventID,
			State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "inspect after stream recreation",
		}, "")
		if recreatedRep.FirstSeq != 0 || recreatedRep.LastSeq != 0 || recreatedRep.HistoryComplete ||
			recreatedRep.EligibleForRetry || recreatedRep.NextAction != eventsrepair.NextEscalateIncompleteHistory {
			t.Fatalf("recreated stream must report incomplete history: %+v", recreatedRep)
		}
		invokeRepair(t, cfgPath, eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: recreatedOb.jobID, EventID: recreatedOb.eventID,
			State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
			Reason: "must refuse retry on recreated stream", DependentOutcome: "unverified",
		}, outboxrepair.ErrHistory.Error())

		_, err = invAdmin.Exec(ctx, `UPDATE app.river_job
			SET state='discarded', attempt=2, max_attempts=2,
				attempted_at=now(), finalized_at=now(),
				errors=ARRAY[jsonb_build_object('at', to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'), 'attempt', 1, 'error', 'rescued')]
			WHERE id=$1`, rescuedOb.jobID)
		check(t, err)
		rescuedRep := invokeRepair(t, cfgPath, eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: rescuedOb.jobID, EventID: rescuedOb.eventID,
			State: "discarded", Attempt: 2, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "rescued multi-attempt across recreated stream",
		}, "")
		if rescuedRep.HistoryComplete || rescuedRep.EligibleForRetry || rescuedRep.NextAction != eventsrepair.NextEscalateIncompleteHistory {
			t.Fatalf("rescued job across recreated stream must report incomplete history: %+v", rescuedRep)
		}
		invokeRepair(t, cfgPath, eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: rescuedOb.jobID, EventID: rescuedOb.eventID,
			State: "discarded", Attempt: 2, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
			Reason: "must refuse rescued job across recreated stream", DependentOutcome: "unverified",
		}, outboxrepair.ErrHistory.Error())

		_, err = invAdmin.Exec(ctx, `UPDATE app.river_job
			SET state='cancelled', attempt=0, attempted_at=now(), finalized_at=now()
			WHERE id=$1`, softStoppedOb.jobID)
		check(t, err)
		softRep := invokeRepair(t, cfgPath, eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: softStoppedOb.jobID, EventID: softStoppedOb.eventID,
			State: "cancelled", Attempt: 0, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "soft-stopped attempt across recreated stream",
		}, "")
		if softRep.HistoryComplete || softRep.EligibleForRetry || softRep.NextAction != eventsrepair.NextEscalateIncompleteHistory {
			t.Fatalf("soft-stopped job across recreated stream must report incomplete history: %+v", softRep)
		}
		invokeRepair(t, cfgPath, eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: softStoppedOb.jobID, EventID: softStoppedOb.eventID,
			State: "cancelled", Attempt: 0, Actor: "ops-invitations", Action: eventsrepair.ActionRetry,
			Reason: "must refuse soft-stopped job across recreated stream", DependentOutcome: "unverified",
		}, outboxrepair.ErrHistory.Error())

		_, err = invAdmin.Exec(ctx, `UPDATE app.river_job
			SET state='cancelled', attempt=0, attempted_at=NULL, finalized_at=now()
			WHERE id=$1`, neverAttemptedOb.jobID)
		check(t, err)
		neverRep := invokeRepair(t, cfgPath, eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: neverAttemptedOb.jobID, EventID: neverAttemptedOb.eventID,
			State: "cancelled", Attempt: 0, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "cancelled before any attempt",
		}, "")
		if !neverRep.HistoryComplete || !neverRep.EligibleForRetry || neverRep.NextAction != eventsrepair.NextRetryOrDispose {
			t.Fatalf("never-attempted cancelled job should remain eligible on clean stream: %+v", neverRep)
		}
		dispose := eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: neverAttemptedOb.jobID, EventID: neverAttemptedOb.eventID,
			State: "cancelled", Attempt: 0, Actor: "ops-invitations", Action: eventsrepair.ActionDispose,
			Reason: "invitation revoked", DependentOutcome: "no mail required",
		}
		disposed := invokeRepair(t, cfgPath, dispose, "")
		if disposed.NextAction != eventsrepair.NextDisposed || disposed.EligibleForRetry {
			t.Fatalf("disposed job still eligible: %+v", disposed)
		}
		expect(t, invAdmin, `SELECT state='cancelled' AND EXISTS (SELECT FROM app.publication_repair
			WHERE job_id=$1 AND approval_id=$2 AND action='dispose') FROM app.river_job WHERE id=$1`, dispose.JobID, dispose.ID)
		dispose.ID, dispose.Action = uuid.Must(uuid.NewV7()).String(), eventsrepair.ActionRetry
		invokeRepair(t, cfgPath, dispose, outboxrepair.ErrIneligible.Error())

		conflictMsg, err := producer.Created(recreatedOb.eventID, uuid.Must(uuid.NewV7()).String(), time.Now().UTC())
		check(t, err)
		_, err = publisher.Publish(ctx, contract.Stream, &nats.Msg{
			Subject: conflictMsg.Subject, Header: conflictMsg.Header, Data: conflictMsg.Data,
		})
		check(t, err)
		invokeRepair(t, cfgPath, eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: recreatedOb.jobID, EventID: recreatedOb.eventID,
			State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionInspect, Reason: "conflicting stream content under event_id",
		}, outboxrepair.ErrHistory.Error())
	})

	t.Run("database_errors_distinct_from_ineligible_and_history", func(t *testing.T) {
		dbErrOb := saveObligation(t, "db-err@example.test")
		_, err := invAdmin.Exec(ctx, `UPDATE app.river_job SET state='discarded', attempt=1, attempted_at=now(), finalized_at=now() WHERE id=$1`, dbErrOb.jobID)
		check(t, err)
		dbErrEvidence, err := outboxrepair.Inspect(ctx, recClient.JS, dbErrOb.pub)
		check(t, err)
		a := eventsrepair.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: dbErrOb.jobID, EventID: dbErrOb.eventID,
			State: "discarded", Attempt: 1, Actor: "ops-invitations", Action: eventsrepair.ActionDispose,
			Reason: "db error classification", DependentOutcome: "none",
		}
		requireSQLState := func(t *testing.T, err error, code string) {
			t.Helper()
			pgErr, ok := errors.AsType[*pgconn.PgError](err)
			if !ok || pgErr.Code != code || errors.Is(err, outboxrepair.ErrIneligible) || errors.Is(err, outboxrepair.ErrHistory) {
				t.Fatalf("want SQLSTATE %s distinct from ineligible/history, got %v", code, err)
			}
		}

		t.Run("malformed_arguments", func(t *testing.T) {
			_, err := invAdmin.Exec(ctx, `UPDATE app.river_job SET args=jsonb_set(args, '{envelope_version}', '"unknown"') WHERE id=$1`, a.JobID)
			check(t, err)
			defer func() {
				_, err := invAdmin.Exec(ctx, "UPDATE app.river_job SET args=$1 WHERE id=$2", dbErrOb.pub, a.JobID)
				check(t, err)
			}()
			tx, err := invWorkerPool.Begin(ctx)
			check(t, err)
			defer func() { check(t, tx.Rollback(ctx)) }()
			if _, err := eventsrepair.Record(ctx, tx, a, dbErrEvidence); !errors.Is(err, outboxrepair.ErrIneligible) {
				t.Errorf("malformed locked job: %v, want ineligible", err)
			}
			invokeRepair(t, cfgPath, a, outboxrepair.ErrIneligible.Error())
			expect(t, invAdmin, "SELECT NOT EXISTS (SELECT FROM app.publication_repair WHERE approval_id=$1)", a.ID)
		})

		t.Run("missing_table", func(t *testing.T) {
			_, err := invAdmin.Exec(ctx, "ALTER TABLE app.publication_repair RENAME TO publication_repair_unavailable")
			check(t, err)
			defer func() {
				_, err := invAdmin.Exec(ctx, "ALTER TABLE app.publication_repair_unavailable RENAME TO publication_repair")
				check(t, err)
			}()
			raw, err := json.Marshal(a)
			check(t, err)
			check(t, os.WriteFile(approvalPath, raw, 0o600))
			_, err = eventsrepair.Run(ctx, cfgPath)
			requireSQLState(t, err, "42P01")
			invokeRepair(t, cfgPath, a, "publication_repair_unavailable")
		})

		t.Run("conflicting_job_lock", func(t *testing.T) {
			holder, err := invAdmin.Begin(ctx)
			check(t, err)
			defer func() { check(t, holder.Rollback(ctx)) }()
			_, err = holder.Exec(ctx, "SELECT id FROM app.river_job WHERE id=$1 FOR UPDATE", dbErrOb.jobID)
			check(t, err)
			tx, err := invWorkerPool.Begin(ctx)
			check(t, err)
			defer func() { check(t, tx.Rollback(ctx)) }()
			_, err = eventsrepair.Record(ctx, tx, a, dbErrEvidence)
			requireSQLState(t, err, "55P03")
		})

		t.Run("closed_transaction", func(t *testing.T) {
			tx, err := invWorkerPool.Begin(ctx)
			check(t, err)
			check(t, tx.Rollback(ctx))
			_, err = eventsrepair.Record(ctx, tx, a, dbErrEvidence)
			if !errors.Is(err, pgx.ErrTxClosed) || errors.Is(err, outboxrepair.ErrIneligible) || errors.Is(err, outboxrepair.ErrHistory) {
				t.Fatalf("closed tx got %v, want pgx.ErrTxClosed", err)
			}
		})
	})
}
