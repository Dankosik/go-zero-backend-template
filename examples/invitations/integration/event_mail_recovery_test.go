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
	"slices"
	"strings"
	"sync"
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
	relayworker "example.com/backend/examples/invitations/events/worker"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/examples/invitations/rpc/mailserver"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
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
	"example.com/backend/tests/fixtures/pgtest"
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
	cluster.Prepare(t, "mail", "worker")
	_, err := migrate.Run(ctx, migrate.Options{
		Owner: "mail", Roles: []string{"worker"}, River: jobsmigrate.River{},
		Dir: "../events/mail/migrations", VerifyFile: "../events/mail/verify.sql",
		Config: cluster.Config("mail_migrator"),
	})
	check(t, err)

	admin, err := pgx.Connect(ctx, cluster.AdminDSN("mail"))
	check(t, err)
	defer admin.Close(t.Context())
	pool, err := postgres.NewWorkerPool(ctx, "mail", cluster.Config("mail_worker"))
	check(t, err)
	defer pool.Close()

	apply, err := mailsub.NewApply()
	check(t, err)

	t.Run("pending_to_accepted_and_job_cleanup_race", func(t *testing.T) {
		eventID := uuid.Must(uuid.NewV7())
		invID := uuid.Must(uuid.NewV7()).String()
		msg, err := producer.Created(eventID.String(), invID, time.Now().UTC())
		check(t, err)
		d := inbox.Delivery{
			LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: 1, Message: msg,
		}
		check(t, inbox.Process(ctx, pool, d, apply))

		mailSrv := mailtest.Start(t)
		resendClient, err := resend.New(mailSrv.Config("Invitations <no-reply@example.test>"))
		check(t, err)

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
			runCtx, stop := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- jobs.Run(runCtx, pool, reg) }()
			awaitSQL(t, ctx, admin, `SELECT d.status='accepted' AND j.state='completed'
				FROM app.mail_deliveries d JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
				WHERE d.source_id=$1`, invID)
			stop()
			check(t, <-done)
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
		eventID := uuid.Must(uuid.NewV7())
		invID := uuid.Must(uuid.NewV7()).String()
		msg, err := producer.Created(eventID.String(), invID, time.Now().UTC())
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
		invID := uuid.Must(uuid.NewV7()).String()
		_, err := admin.Exec(ctx, `INSERT INTO app.mail_deliveries
			(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
			VALUES ($1, $2, 'other_kind', $3, 'invitation', 1, now() + interval '1 hour')`,
			uuid.Must(uuid.NewV7()), "invitation:"+invID, invID)
		check(t, err)

		eventID := uuid.Must(uuid.NewV7())
		msg, err := producer.Created(eventID.String(), invID, time.Now().UTC())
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
			ID: uuid.Must(uuid.NewV7()).String(), Actor: "ops-mail", Consumer: mailsub.LogicalConsumer,
			CaseID: caseID, Action: redrive.ActionRedrive, Reason: "attempt redrive against conflicting delivery", Budget: 1,
		}, redrive.Handler{Apply: apply, Match: mailsub.Match})
		if !errors.Is(err, redrive.ErrDenied) {
			t.Fatalf("redrive with conflicting existing delivery = %v, want redrive.ErrDenied", err)
		}
		expect(t, admin, `SELECT count(*)=1 AND bool_and(result='refused')
			FROM app.inbox_recovery WHERE quarantine_id=$1`, caseID)
	})

	t.Run("query_plan_uses_river_args_gin_index", func(t *testing.T) {
		_, err = admin.Exec(ctx, `INSERT INTO app.river_job (kind, queue, args, max_attempts, state, finalized_at)
			SELECT 'mail_send_v1', 'mail', jsonb_build_object('delivery_id', gen_random_uuid()::text), 5, 'completed', now()
			FROM generate_series(1, 20000)`)
		check(t, err)
		eventID := uuid.Must(uuid.NewV7())
		invID := uuid.Must(uuid.NewV7()).String()
		msg, err := producer.Created(eventID.String(), invID, time.Now().UTC())
		check(t, err)
		d := inbox.Delivery{
			LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: 4, Message: msg,
		}
		check(t, inbox.Process(ctx, pool, d, apply))
		_, err = admin.Exec(ctx, "VACUUM ANALYZE app.river_job, app.mail_deliveries")
		check(t, err)

		var capturedSQL string
		var capturedArgs []any
		check(t, inbox.Transact(ctx, pool, func(tx pgx.Tx) error {
			hooked := &queryRowHookTx{
				Tx: tx,
				onQuery: func(sql string, args []any) {
					if strings.Contains(sql, "FROM app.mail_deliveries") {
						capturedSQL = sql
						capturedArgs = slices.Clone(args)
					}
				},
			}
			matched, matchErr := mailsub.Match(ctx, hooked, d)
			if matchErr != nil || !matched {
				t.Fatalf("Match on 20k-job table = (%v, %v), want (true, nil)", matched, matchErr)
			}
			return nil
		}))
		if capturedSQL == "" {
			t.Fatal("failed to capture Match SQL query")
		}

		rows, err := pool.Query(ctx, "EXPLAIN (ANALYZE, BUFFERS) "+capturedSQL, capturedArgs...)
		check(t, err)
		defer rows.Close()
		var lines []string
		for rows.Next() {
			var line string
			check(t, rows.Scan(&line))
			lines = append(lines, line)
		}
		check(t, rows.Err())
		plan := strings.Join(lines, "\n")
		if !strings.Contains(plan, "river_job_args_index") {
			t.Fatalf("expected Match query plan to use river_job_args_index:\n%s", plan)
		}
	})
}

func TestEventMailReconcileAndRedrive(t *testing.T) {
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

	brokerSrv := broker.StartInvitations(t)
	publisher := connect(t, brokerSrv, broker.Publisher)
	provisioner := connect(t, brokerSrv, broker.Provisioner)

	certDir := t.TempDir()
	check(t, mtls.WriteServer(certDir, "invitations-mail.test", time.Now(), "mail-worker.test"))
	rpcAddr := freeAddress(t)
	sourceBin := filepath.Join(certDir, "mail-source")
	reconcileBin := filepath.Join(certDir, "inbox-reconcile")
	redriveBin := filepath.Join(certDir, "inbox-redrive")
	for _, b := range []struct{ out, pkg string }{
		{sourceBin, "../events/cmd/mail-source"},
		{reconcileBin, "../events/mail/cmd/inbox-reconcile"},
		{redriveBin, "../events/mail/cmd/inbox-redrive"},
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
				CAFile:   filepath.Join(certDir, "ca.pem"),
				CertFile: filepath.Join(certDir, "server.pem"),
				KeyFile:  filepath.Join(certDir, "server.key"),
			},
			AllowedPeers: []string{"mail-worker.test"},
		},
	})
	check(t, err)
	sourceCfgPath := filepath.Join(certDir, "mail-source.yaml")
	check(t, os.WriteFile(sourceCfgPath, sourceCfgRaw, 0o600))
	rpcProc := &childProc{cmd: exec.Command(sourceBin, "-f", sourceCfgPath)}
	rpcProc.cmd.Stdout, rpcProc.cmd.Stderr = &rpcProc.logs, &rpcProc.logs
	check(t, rpcProc.cmd.Start())
	t.Cleanup(func() { rpcProc.stop(t) })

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
	awaitCond(t, ctx, "mail RPC ready", func() bool { return rpcclient.Ready(ctx, workerConn) })
	sourceClient := invmailv1.NewInvitationsMailServiceClient(workerConn)

	mailSrv := mailtest.Start(t)
	resendClient, err := resend.New(mailSrv.Config("Invitations <no-reply@example.test>"))
	check(t, err)

	writeReconcileCfg := func(name, role, gen string) string {
		t.Helper()
		raw, err := json.Marshal(map[string]any{
			"Postgres":        cluster.Config("mail_worker"),
			"JetStream":       brokerSrv.Config(role),
			"LogicalConsumer": mailsub.LogicalConsumer,
			"Durable":         mailsub.DefaultDurable,
			"Generation":      gen,
		})
		check(t, err)
		p := filepath.Join(certDir, name)
		check(t, os.WriteFile(p, raw, 0o600))
		return p
	}
	reconcileCfg := writeReconcileCfg("reconcile-g1.json", broker.Recovery, "g1")
	runReconcile := func(cfgPath string, args ...string) reconcile.Report {
		t.Helper()
		cmd := exec.CommandContext(ctx, reconcileBin, append([]string{"-f", cfgPath}, args...)...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("inbox-reconcile %v: %v\nstdout: %s\nstderr: %s", args, err, stdout.String(), stderr.String())
		}
		var rep reconcile.Report
		check(t, json.Unmarshal(stdout.Bytes(), &rep))
		return rep
	}
	runReconcileFail := func(cfgPath string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, reconcileBin, append([]string{"-f", cfgPath}, args...)...)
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
	runRedrive := func(a redrive.Approval) (redrive.Report, []byte, error) {
		raw, err := json.Marshal(map[string]any{"Postgres": cluster.Config("mail_worker"), "Approval": a})
		if err != nil {
			return redrive.Report{}, nil, err
		}
		cfgPath := filepath.Join(certDir, "redrive-"+a.ID+".json")
		if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
			return redrive.Report{}, nil, err
		}
		cmd := exec.CommandContext(ctx, redriveBin, "-f", cfgPath)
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

	const reconcileAccessErr = "mail_reconcile_access_failed"
	for _, grant := range []struct {
		name   string
		revoke string
		grant  string
	}{
		{
			name:   "gap_insert_reason",
			revoke: "REVOKE INSERT (reason) ON app.inbox_reconcile_gaps FROM mail_worker",
			grant:  "GRANT INSERT (reason) ON app.inbox_reconcile_gaps TO mail_worker",
		},
		{
			name:   "subscription_insert_only",
			revoke: "REVOKE INSERT ON app.inbox_subscription FROM mail_worker",
			grant:  "GRANT INSERT ON app.inbox_subscription TO mail_worker",
		},
		{
			name:   "quarantine_insert_only",
			revoke: "REVOKE INSERT ON app.inbox_quarantine FROM mail_worker",
			grant:  "GRANT INSERT ON app.inbox_quarantine TO mail_worker",
		},
	} {
		_, err = mailAdmin.Exec(ctx, grant.revoke)
		check(t, err)
		out := runReconcileFail(reconcileCfg, "-init", "-start", "1", "-window", "5m")
		_, err = mailAdmin.Exec(ctx, grant.grant)
		check(t, err)
		if !strings.Contains(out, reconcileAccessErr) {
			t.Fatalf("revoked %s output = %q, want %q", grant.name, out, reconcileAccessErr)
		}
	}

	_, err = mailAdmin.Exec(ctx, "ALTER TABLE app.inbox_reconcile_gaps RENAME TO inbox_reconcile_gaps_missing")
	check(t, err)
	missingSchemaOut := runReconcileFail(reconcileCfg, "-init", "-start", "1", "-window", "5m")
	_, err = mailAdmin.Exec(ctx, "ALTER TABLE app.inbox_reconcile_gaps_missing RENAME TO inbox_reconcile_gaps")
	check(t, err)
	if strings.Contains(missingSchemaOut, reconcileAccessErr) || !strings.Contains(missingSchemaOut, "reconciliation incomplete") {
		t.Fatalf("missing reconcile table output = %q, want generic incomplete error distinct from access failure", missingSchemaOut)
	}

	mailSubRecCfg := writeReconcileCfg("reconcile-mail-sub.json", broker.MailSubscriber, "g1")
	runReconcileFail(mailSubRecCfg, "-init", "-start", "1", "-window", "5m")

	enqueueEvent, err := producer.New()
	check(t, err)
	teamID := uuid.Must(uuid.NewV7()).String()
	creatorID := uuid.Must(uuid.NewV7()).String()
	createAndPublish := func(email string, wantSeq uint64) (string, string) {
		t.Helper()
		invID := uuid.Must(uuid.NewV7()).String()
		check(t, pgx.BeginFunc(ctx, invAppPool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `INSERT INTO app.invitations (team_id, id, created_by, email) VALUES ($1,$2,$3,$4)`,
				teamID, invID, creatorID, email); err != nil {
				return err
			}
			return enqueueEvent(ctx, tx, invID)
		}))
		var eventID string
		check(t, invAdmin.QueryRow(ctx, `SELECT args->>'event_id' FROM app.river_job
			WHERE queue='publish' AND args#>>'{immutable_attributes,ce-subject,0}'=$1`, invID).Scan(&eventID))
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- relayworker.Run(runCtx, invWorkerPool, publisher.Publish) }()
		awaitSQL(t, ctx, invAdmin, `SELECT state='completed' AND (metadata->'publication'->>'sequence')::bigint=$2
			FROM app.river_job WHERE args->>'event_id'=$1`, eventID, wantSeq)
		stop()
		check(t, <-done)
		return invID, eventID
	}

	exhaustMailConsumer := func(seq uint64) js.Stream {
		t.Helper()
		subClient := connect(t, brokerSrv, broker.MailSubscriber)
		cons, err := subClient.Bind(ctx, jetstream.ConsumerSpec{Stream: contract.Stream, Durable: mailsub.DefaultDurable, Subject: contract.Created.Subject, HandlerBudget: inbox.HandlerBudget})
		check(t, err)
		alerts, err := provisioner.JS.Stream(ctx, "JS_ADVISORIES")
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
		checkClient := connect(t, brokerSrv, broker.MailSubscriber)
		checkCons, err := checkClient.Bind(ctx, jetstream.ConsumerSpec{Stream: contract.Stream, Durable: mailsub.DefaultDurable, Subject: contract.Created.Subject, HandlerBudget: inbox.HandlerBudget})
		check(t, err)
		awaitCond(t, ctx, "consumer exhausted", func() bool {
			info, err := checkCons.Info(ctx)
			return err == nil && info.NumPending == 0 && info.NumAckPending == 0
		})
		return alerts
	}

	runMailWorkerUntil := func(cond string, args ...any) {
		t.Helper()
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			done <- mailwkr.Run(runCtx, mailWorkerPool, resendClient, sourceClient, 1, 1500*time.Millisecond, 2*time.Second)
		}()
		defer func() { stop(); check(t, <-done) }()
		awaitSQL(t, ctx, mailAdmin, cond, args...)
	}

	const firstEmail = "lost-final@example.test"
	inv1, evt1 := createAndPublish(firstEmail, 1)

	initial := runReconcile(reconcileCfg, "-init", "-start", "1", "-window", "5m")
	if initial.Pending != 1 || initial.Captured != 0 || initial.EarliestDeadline == nil || initial.OpenRanges != 0 {
		t.Fatalf("unexpected initial grace scan: %+v", initial)
	}
	if out := runReconcileFail(reconcileCfg, "-init", "-start", "2", "-window", "5m"); !strings.Contains(out, "verify subscription") {
		t.Fatalf("mismatched start registration output = %q", out)
	}

	alerts := exhaustMailConsumer(1)
	check(t, alerts.Purge(ctx))
	expect(t, mailAdmin, `SELECT NOT EXISTS(TABLE app.inbox) AND NOT EXISTS(TABLE app.mail_deliveries) AND NOT EXISTS(TABLE app.inbox_quarantine)`)

	detected := runReconcile(reconcileCfg, "-window", "1ms")
	if detected.Captured != 1 || detected.Pending != 0 || detected.Advisories != 0 || !detected.AdvisoriesAvailable || detected.OpenRanges != 0 {
		t.Fatalf("unexpected lost-final capture report: %+v", detected)
	}
	var case1 string
	check(t, mailAdmin.QueryRow(ctx, `SELECT quarantine_id::text FROM app.inbox_quarantine
		WHERE logical_consumer=$1 AND stream_generation='g1' AND stream_sequence=1 AND failure_code='missing'`,
		mailsub.LogicalConsumer).Scan(&case1))
	if mailSrv.Calls() != 0 {
		t.Fatalf("reconcile scan contacted mail provider (%d calls)", mailSrv.Calls())
	}

	rep1, _, err := runRedrive(redrive.Approval{
		ID: uuid.Must(uuid.NewV7()).String(), Actor: "ops-mail", Consumer: mailsub.LogicalConsumer,
		CaseID: case1, Action: redrive.ActionRedrive, Reason: "recover lost final delivery", Budget: 1,
	})
	check(t, err)
	if rep1.State != redrive.StateResolvedRedriven || rep1.EventID != evt1 {
		t.Fatalf("unexpected redrive report for lost final delivery: %+v", rep1)
	}
	expect(t, mailAdmin, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
		AND (SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$2 AND status='pending' AND attempt_count=0 AND uncertain_since IS NULL)
		AND (SELECT count(*)=1 FROM app.river_job WHERE queue='mail' AND state='available')`, evt1, inv1)

	runMailWorkerUntil(`SELECT status='accepted' AND attempt_count=1 FROM app.mail_deliveries WHERE source_id=$1`, inv1)
	var del1 string
	check(t, mailAdmin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", inv1).Scan(&del1))
	if sent, ok := mailSrv.ByKey(del1); !ok || len(sent.To) != 1 || sent.To[0] != firstEmail || mailSrv.Calls() != 1 {
		t.Fatalf("unexpected delivered email after redrive: ok=%v msg=%+v calls=%d", ok, sent, mailSrv.Calls())
	}

	repeatScan := runReconcile(reconcileCfg, "-window", "1ms")
	if repeatScan.Captured != 0 || repeatScan.Pending != 0 || repeatScan.ThroughSequence != 1 || repeatScan.OpenRanges != 0 {
		t.Fatalf("unexpected repeat scan after recovery: %+v", repeatScan)
	}
	if _, _, err := runRedrive(redrive.Approval{
		ID: uuid.Must(uuid.NewV7()).String(), Actor: "ops-mail", Consumer: mailsub.LogicalConsumer,
		CaseID: case1, Action: redrive.ActionRedrive, Reason: "repeat redrive must fail", Budget: 1,
	}); err == nil {
		t.Fatal("second redrive on already resolved case succeeded")
	}
	if mailSrv.Calls() != 1 {
		t.Fatalf("repeat scan/redrive caused extra email sends: %d", mailSrv.Calls())
	}

	const secondEmail = "race-advisory@example.test"
	inv2, evt2 := createAndPublish(secondEmail, 2)
	_ = exhaustMailConsumer(2)
	advisoryScan := runReconcile(reconcileCfg, "-window", "5m")
	if advisoryScan.Advisories != 1 || advisoryScan.Captured != 1 || advisoryScan.Pending != 0 {
		t.Fatalf("expected immediate advisory capture inside grace window: %+v", advisoryScan)
	}
	var case2 string
	check(t, mailAdmin.QueryRow(ctx, `SELECT quarantine_id::text FROM app.inbox_quarantine
		WHERE logical_consumer=$1 AND stream_generation='g1' AND stream_sequence=2 AND failure_code='exhausted'`,
		mailsub.LogicalConsumer).Scan(&case2))

	recClient := connect(t, brokerSrv, broker.Recovery)
	invStream, err := recClient.JS.Stream(ctx, contract.Stream)
	check(t, err)
	raw2, err := invStream.GetMsg(ctx, 2)
	check(t, err)
	deliv2 := inbox.Delivery{
		LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: 2,
		Message: event.Message{Subject: raw2.Subject, Header: raw2.Header, Data: raw2.Data},
	}
	applyFn, err := mailsub.NewApply()
	check(t, err)

	startRace := make(chan struct{})
	var wg sync.WaitGroup
	var ordinaryErr, redriveErr error
	var raceReport redrive.Report
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-startRace
		ordinaryErr = inbox.Process(ctx, mailWorkerPool, deliv2, applyFn)
	}()
	go func() {
		defer wg.Done()
		<-startRace
		raceReport, _, redriveErr = runRedrive(redrive.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), Actor: "ops-mail", Consumer: mailsub.LogicalConsumer,
			CaseID: case2, Action: redrive.ActionRedrive, Reason: "concurrent redrive vs ordinary delivery", Budget: 1,
		})
	}()
	close(startRace)
	wg.Wait()
	if ordinaryErr != nil || redriveErr != nil || raceReport.State != redrive.StateResolvedRedriven {
		t.Fatalf("concurrent delivery vs redrive failed: ordinaryErr=%v redriveErr=%v report=%+v", ordinaryErr, redriveErr, raceReport)
	}
	expect(t, mailAdmin, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
		AND (SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$2 AND status='pending' AND attempt_count=0 AND uncertain_since IS NULL)
		AND (SELECT count(*)=1 FROM app.river_job WHERE queue='mail' AND args @> jsonb_build_object('delivery_id', (SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$2)))`,
		evt2, inv2)

	var del2 string
	check(t, mailAdmin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", inv2).Scan(&del2))
	_, err = mailAdmin.Exec(ctx, `UPDATE app.river_job SET max_attempts=1
		WHERE queue='mail' AND args @> jsonb_build_object('delivery_id', $1::text)`, del2)
	check(t, err)
	mailSrv.QueueFor(del2, mailtest.Action{DropAfterAccept: true})
	runMailWorkerUntil(`SELECT d.status='uncertain' AND d.attempt_count=1 AND d.uncertain_since IS NOT NULL
		AND j.state='discarded' AND j.attempt=1 FROM app.mail_deliveries d
		JOIN app.river_job j ON j.args @> jsonb_build_object('delivery_id', d.delivery_id::text)
		WHERE d.delivery_id=$1`, del2)
	callsAfterUncertain := mailSrv.Calls()
	if sent, ok := mailSrv.ByKey(del2); !ok || len(sent.To) != 1 || sent.To[0] != secondEmail || callsAfterUncertain != 2 {
		t.Fatalf("lost response should leave one accepted mail for each invitation, calls=%d", callsAfterUncertain)
	}

	check(t, inbox.Process(ctx, mailWorkerPool, deliv2, applyFn))
	dupEvt2 := uuid.Must(uuid.NewV7())
	dupMsg2, err := producer.Created(dupEvt2.String(), inv2, time.Now().UTC())
	check(t, err)
	check(t, inbox.Process(ctx, mailWorkerPool, inbox.Delivery{
		LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1", Sequence: 99, Message: dupMsg2,
	}, applyFn))
	expect(t, mailAdmin, `SELECT status='uncertain' AND attempt_count=1 AND uncertain_since IS NOT NULL
		FROM app.mail_deliveries WHERE delivery_id=$1`, del2)
	expect(t, mailAdmin, `SELECT count(*)=1 AND bool_and(state='discarded' AND attempt=1) FROM app.river_job WHERE queue='mail'
		AND args @> jsonb_build_object('delivery_id', $1::text)`, del2)
	if mailSrv.Calls() != callsAfterUncertain {
		t.Fatalf("replay resumed uncertain mail: calls=%d want %d", mailSrv.Calls(), callsAfterUncertain)
	}

	raw1, err := invStream.GetMsg(ctx, 1)
	check(t, err)
	otherInv := uuid.Must(uuid.NewV7()).String()
	conflictHdr := make(nats.Header, len(raw1.Header))
	for k, vals := range raw1.Header {
		conflictHdr[k] = slices.Clone(vals)
	}
	conflictHdr["ce-subject"] = []string{otherInv}
	conflictBytes := append([]byte{10, byte(len(otherInv))}, otherInv...)
	conflictAck, err := publisher.Publish(ctx, contract.Stream, &nats.Msg{
		Subject: raw1.Subject, Header: conflictHdr, Data: conflictBytes,
	})
	check(t, err)
	if conflictAck.Duplicate || conflictAck.Sequence != 3 {
		t.Fatalf("unexpected conflict publish: %+v", conflictAck)
	}

	v2Binding := contract.Created
	v2Binding.Type = "example.invitations.created.v2"
	v2Msg, err := v2Binding.Encode(uuid.Must(uuid.NewV7()).String(), otherInv, 1, time.Now().UTC(), conflictBytes)
	check(t, err)
	v2Ack, err := publisher.Publish(ctx, contract.Stream, &nats.Msg{
		Subject: v2Msg.Subject, Header: v2Msg.Header, Data: v2Msg.Data,
	})
	check(t, err)
	if v2Ack.Sequence != 4 {
		t.Fatalf("unexpected v2 publish: %+v", v2Ack)
	}
	if err := inbox.Process(ctx, mailWorkerPool, inbox.Delivery{
		LogicalConsumer: mailsub.LogicalConsumer, Stream: contract.Stream, Generation: "g1-direct", Sequence: 1, Message: v2Msg,
	}, applyFn); !errors.Is(err, inbox.ErrQuarantined) {
		t.Fatalf("direct v2 delivery = %v, want inbox.ErrQuarantined", err)
	}
	expect(t, mailAdmin, `SELECT count(*)=1 FROM app.inbox_quarantine
		WHERE stream_generation='g1-direct' AND stream_sequence=1 AND failure_code='incompatible'`)

	conflictScan := runReconcile(reconcileCfg, "-window", "1ms")
	if conflictScan.Captured != 2 || conflictScan.Pending != 0 || conflictScan.OpenRanges != 0 {
		t.Fatalf("expected conflict and v2 captures: %+v", conflictScan)
	}
	var conflictCase, incompatCase string
	check(t, mailAdmin.QueryRow(ctx, `SELECT quarantine_id::text FROM app.inbox_quarantine
		WHERE stream_generation='g1' AND stream_sequence=3 AND failure_code='conflict'`).Scan(&conflictCase))
	check(t, mailAdmin.QueryRow(ctx, `SELECT quarantine_id::text FROM app.inbox_quarantine
		WHERE stream_generation='g1' AND stream_sequence=4 AND failure_code='missing'`).Scan(&incompatCase))
	for _, cid := range []string{conflictCase, incompatCase} {
		if _, _, err := runRedrive(redrive.Approval{
			ID: uuid.Must(uuid.NewV7()).String(), Actor: "ops-mail", Consumer: mailsub.LogicalConsumer,
			CaseID: cid, Action: redrive.ActionRedrive, Reason: "must refuse conflict or incompatible", Budget: 1,
		}); err == nil {
			t.Fatalf("redrive of %s unexpectedly succeeded", cid)
		}
	}
	expect(t, mailAdmin, `SELECT count(*)=1 AND bool_and(result='refused') FROM app.inbox_recovery WHERE quarantine_id=$1`, incompatCase)
	expect(t, mailAdmin, `SELECT status='accepted' AND source_id=$1 FROM app.mail_deliveries WHERE delivery_id=$2`, inv1, del1)

	_, _ = createAndPublish("expired-history@example.test", 5)
	graceBeforePurge := runReconcile(reconcileCfg, "-window", "5m")
	if graceBeforePurge.Pending != 1 || graceBeforePurge.ThroughSequence != 5 || graceBeforePurge.OpenRanges != 0 {
		t.Fatalf("expected seq 5 pending before purge: %+v", graceBeforePurge)
	}
	adminStream, err := provisioner.JS.Stream(ctx, contract.Stream)
	check(t, err)
	check(t, adminStream.Purge(ctx))
	gapScan := runReconcile(reconcileCfg, "-window", "5m")
	if gapScan.Pending != 0 || gapScan.OpenRanges != 1 || gapScan.OldestOpenAt == nil {
		t.Fatalf("expected open unverified range after purge: %+v", gapScan)
	}
	expect(t, mailAdmin, `SELECT count(*)=1 FROM app.inbox_reconcile_gaps
		WHERE logical_consumer=$1 AND stream_generation='g1' AND from_sequence=5 AND to_sequence=5 AND state='open'`,
		mailsub.LogicalConsumer)

	closeGapSQL := `UPDATE app.inbox_reconcile_gaps
		SET state='disposed', resolved_by='ops-owner', resolved_at=clock_timestamp(), note='verified with producer archive'
		WHERE logical_consumer=$1 AND stream_generation='g1' AND from_sequence=5 AND to_sequence=5 AND state='open'`
	_, err = mailWorkerPool.Exec(ctx, closeGapSQL, mailsub.LogicalConsumer)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != "42501" {
		t.Fatalf("mail_worker closing reconcile gap = %v, want SQLSTATE 42501", err)
	}
	migratorConn, err := pgx.Connect(ctx, cluster.DSN("mail_migrator"))
	check(t, err)
	defer migratorConn.Close(t.Context())
	tag, err := migratorConn.Exec(ctx, closeGapSQL, mailsub.LogicalConsumer)
	check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatalf("owner gap closure affected %d rows, want 1", tag.RowsAffected())
	}

	streamCfg := adminStream.CachedInfo().Config
	check(t, provisioner.JS.DeleteStream(ctx, contract.Stream))
	_, err = provisioner.JS.CreateStream(ctx, streamCfg)
	check(t, err)
	if out := runReconcileFail(reconcileCfg, "-window", "1ms"); !strings.Contains(out, "source history changed") {
		t.Fatalf("recreated stream under g1 output = %q", out)
	}

	g2Msg, err := producer.Created(uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String(), time.Now().UTC())
	check(t, err)
	_, err = publisher.Publish(ctx, contract.Stream, &nats.Msg{Subject: g2Msg.Subject, Header: g2Msg.Header, Data: g2Msg.Data})
	check(t, err)
	reconcileG2Cfg := writeReconcileCfg("reconcile-g2.json", broker.Recovery, "g2")
	g2Scan := runReconcile(reconcileG2Cfg, "-init", "-start", "1", "-window", "1ms")
	if g2Scan.Generation != "g2" || g2Scan.Captured != 1 || g2Scan.OpenRanges != 0 {
		t.Fatalf("unexpected g2 scan: %+v", g2Scan)
	}
	expect(t, mailAdmin, `SELECT count(DISTINCT stream_generation)=2 FROM app.inbox_quarantine WHERE stream_sequence=1 AND stream_generation IN ('g1', 'g2')`)
	repRaw, err := json.Marshal(g2Scan)
	check(t, err)
	if bytes.Contains(repRaw, []byte(firstEmail)) {
		t.Fatal("reconcile report leaked recipient email")
	}
}
