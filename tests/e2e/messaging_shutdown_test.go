//go:build integration

package e2e_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net"
	"net/http/httptrace"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/probe"
)

func TestOrdersShutdown(t *testing.T) {
	l := newLab(t)
	db := l.admin(t, "orders")
	const connected = "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE usename='orders_app')"
	disconnected := func(t *testing.T) {
		t.Helper()
		await(t, "Orders sessions to close", func() bool { return !verified(t, db, connected) })
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	defer listener.Close()
	conflict := l.start(t, "orders", nil, "-f", l.ordersConfig(t, l.pg.Config("orders_app"), listener.Addr().String()))
	if exitErr, ok := errors.AsType[*exec.ExitError](conflict.wait(t)); !ok || exitErr.ExitCode() != 1 {
		t.Fatal("expected a controlled failure on an occupied port")
	}
	output := conflict.output(t)
	if !strings.Contains(output, "listen_failed") || strings.Contains(output, listener.Addr().String()) || strings.Contains(output, "address already in use") {
		t.Fatal("bind failure did not report a safe reason")
	}
	if !strings.Contains(output, "logger_closing") || strings.Contains(output, "users_done") {
		t.Fatalf("bind failure failed to unwind opened dependencies: %s", output)
	}
	disconnected(t)

	for _, signal := range []syscall.Signal{syscall.SIGTERM, syscall.SIGKILL} {
		t.Run(signal.String(), func(t *testing.T) {
			var wg sync.WaitGroup
			t.Cleanup(wg.Wait)
			gate := l.pg.Gate(t, "orders_app")
			defer gate.Drop()
			addr, api := l.startOrders(t, gate.Config, nil)
			release := barrier(t, db, "draft_request", true)
			result := make(chan reply, 1)
			id := uuid.New().String()
			reqCtx := t.Context()
			wg.Go(func() { result <- request(reqCtx, addr, id, draftBody) })
			blocked(t, db, "orders_app", true)
			gate.Hold()
			release()
			gate.Wait(t)
			var saved string
			readCommit := func() {
				t.Helper()
				check(t, db.QueryRow(t.Context(), "SELECT response::text FROM app.draft_request WHERE idempotency_key=$1", id).Scan(&saved))
			}
			var got reply
			if signal == syscall.SIGKILL {
				readCommit()
				api.kill(t)
				gate.Drop()
				if lost := <-result; lost.err == nil || lost.status != 0 {
					t.Fatal("expected transport failure after losing the committed response")
				}
				if log := api.output(t); strings.Contains(log, "users_done") || strings.Contains(log, "logger_closing") {
					t.Fatal("forced exit reported a clean drain")
				}
				disconnected(t)
				replacement, next := l.startOrders(t, l.pg.Config("orders_app"), nil)
				got = request(t.Context(), replacement, id, draftBody)
				next.stop(t)
			} else {
				if live := probe.Get(t.Context(), "http://"+addr+"/livez", 4096); live.Err != nil || live.Status != 200 {
					t.Fatal("failed to establish keep-alive")
				}
				check(t, api.cmd.Process.Signal(signal))
				api.await(t, "Got signal")
				reused := false
				ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{GotConn: func(conn httptrace.GotConnInfo) { reused = conn.Reused }})
				rejected := uuid.New().String()
				request(ctx, addr, rejected, draftBody).expect(t, 503, "unavailable")
				if !reused {
					t.Fatal("drain check missed the existing connection")
				}
				for route, want := range map[string]int{"/livez": 200, "/readyz": 503} {
					res := probe.Get(t.Context(), "http://"+addr+route, 4096)
					if res.Err != nil || res.Status != want {
						t.Fatalf("%s while draining: %d %v", route, res.Status, res.Err)
					}
				}
				request(t.Context(), addr, rejected, draftBody).expect(t, 503, "unavailable")
				readCommit()
				probe.WaitClosed(t, addr, 1500*time.Millisecond)
				assertSQL(t, db, connected)
				gate.Release()
				got = <-result
				check(t, api.wait(t))
				assertSQL(t, db, "SELECT NOT EXISTS(SELECT FROM app.draft_request WHERE idempotency_key=$1) AND NOT EXISTS(SELECT FROM app.order_draft WHERE idempotency_key=$1)", rejected)
				log := api.output(t)
				lastRequest, done, closing := strings.LastIndex(log, "http request"), strings.Index(log, "users_done"), strings.Index(log, "logger_closing")
				if lastRequest < 0 || lastRequest >= done || done >= closing {
					t.Fatalf("expected requests to drain before final diagnostics: %s", log)
				}
			}
			disconnected(t)
			got.expect(t, 201, "draftId")
			assertSQL(t, db, `SELECT count(*)=1 FROM app.draft_request r
				JOIN app.order_draft d USING(tenant_id, draft_id, principal_id, idempotency_key)
				WHERE r.idempotency_key=$1 AND r.http_status=201 AND r.response=$2::jsonb AND r.response=$3::jsonb`,
				id, saved, got.body)
		})
	}
}

func (l *lab) partialStartup(t *testing.T) {
	t.Helper()
	l.broker.Stop(t)
	cfg := l.auditConfig(t, l.pg.Config("audit_worker"), broker.Subscriber)
	failed := l.start(t, "audit", nil, "-f", cfg)
	if failed.wait(t) == nil || strings.Contains(failed.output(t), "audit_ready") {
		t.Fatal("unavailable broker accepted at startup")
	}
	l.broker.Restart(t)
	gate := l.pg.Gate(t, "audit_worker")
	gate.Hold()
	early := l.start(t, "audit", nil, "-f", l.auditConfig(t, gate.Config, broker.Subscriber))
	gate.Wait(t)
	check(t, early.cmd.Process.Signal(syscall.SIGTERM))
	_ = early.wait(t)
	gate.Drop()
	log := early.output(t)
	if !strings.Contains(log, "audit_stopping") || strings.Contains(log, "audit_ready") || early.cmd.ProcessState.ExitCode() < 0 {
		t.Fatal("subscriber started after shutdown or failed to unwind partial startup")
	}
	db := l.admin(t, "audit")
	await(t, "startup sessions to close", func() bool {
		return verified(t, db, "SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE usename='audit_worker')")
	})
}

func (l *lab) drainBeforePublish(t *testing.T, addr string, stream jetstream.Stream) *process {
	t.Helper()
	request(t.Context(), addr, key, draftBody).expect(t, 201, "draftId")
	marker := t.TempDir() + "/publishing"
	worker := l.startRelay(t, map[string]string{"RELAY_BEFORE_PUBLISH_FILE": marker})
	await(t, "relay paused before publishing", func() bool {
		worker.running(t)
		_, err := os.Stat(marker)
		return err == nil
	})
	worker.stop(t)
	db := l.admin(t, "orders")
	if !strings.Contains(worker.output(t), `"reason":"publication_unconfirmed"`) {
		t.Fatal("publisher interruption missing from the attempt log")
	}
	assertSQL(t, db, `SELECT state IN ('available','retryable','scheduled') AND finalized_at IS NULL
  AND attempt=1 AND errors[1]->>'error'='publication_unconfirmed'
  FROM app.river_job WHERE queue='publish'`)
	info, err := stream.Info(t.Context())
	check(t, err)
	if info.State.Msgs != 0 {
		t.Fatal("interrupted worker published")
	}
	worker = l.startRelay(t, nil)
	await(t, "replacement relay to finish", func() bool {
		worker.running(t)
		return verified(t, db, `SELECT state='completed' AND attempt=2 FROM app.river_job WHERE queue='publish'`)
	})
	return worker
}

func (l *lab) overlap(t *testing.T, addr string, sub jetstream.Consumer) {
	t.Helper()
	db := l.admin(t, "audit")
	release := barrier(t, db, "audit_entry", false)
	interrupted := l.start(t, "audit", nil, "-f", l.auditConfig(t, l.pg.Config("audit_worker"), broker.Subscriber))
	blocked(t, db, "audit_worker", false)
	interrupted.kill(t)
	release()
	assertSQL(t, db, "SELECT NOT EXISTS(TABLE app.inbox) AND NOT EXISTS(TABLE app.audit_entry)")
	info, err := sub.Info(t.Context())
	check(t, err)
	if info.Delivered.Consumer != 1 || info.NumAckPending != 1 || info.AckFloor.Consumer != 0 {
		t.Fatal("interrupted delivery did not remain pending")
	}

	release = barrier(t, db, "audit_entry", true)
	gate := l.pg.Gate(t, "audit_worker")
	first := l.start(t, "audit", nil, "-f", l.auditConfig(t, gate.Config, broker.Subscriber))
	blocked(t, db, "audit_worker", true)
	gate.Hold()
	release()
	gate.Wait(t)
	assertSQL(t, db, `SELECT count(*)=1 FROM app.inbox i JOIN app.audit_entry USING(event_id,logical_consumer)
		WHERE i.stream_sequence=1 AND i.logical_consumer=$1`, auditName)
	info, err = sub.Info(t.Context())
	check(t, err)
	if info.Delivered.Consumer != 2 || info.Delivered.Stream != 1 || info.NumAckPending != 1 || info.AckFloor.Consumer != 0 {
		t.Fatal("expected the original stream entry to be redelivered and pending")
	}
	check(t, first.cmd.Process.Signal(syscall.SIGTERM))
	first.await(t, "audit_stopping")
	request(t.Context(), addr, nextKey, draftBody).expect(t, 201, "draftId")
	replacement := l.start(t, "audit", nil, "-f", l.auditConfig(t, l.pg.Config("audit_worker"), broker.Subscriber))
	replacement.await(t, "audit_ready")
	first.running(t)
	exit := first.wait(t)
	log := first.output(t)
	gate.Drop()
	drained := exit == nil && strings.Contains(log, "audit_drained")
	exitErr, hasExitErr := errors.AsType[*exec.ExitError](exit)
	var ws syscall.WaitStatus
	var wsOK bool
	if hasExitErr {
		ws, wsOK = exitErr.Sys().(syscall.WaitStatus)
	}
	forced := hasExitErr && wsOK && ws.Signal() == syscall.SIGTERM &&
		strings.Contains(log, "going to force kill the process")
	if strings.Count(log, "inbox_received") != 1 || !strings.Contains(log, "inbox_uncertain") || (!drained && !forced) {
		t.Fatalf("subscriber failed to bound shutdown with one admitted delivery: %v\n%s", exit, log)
	}
	t.Logf("Audit with COMMIT reply withheld: drained=%t forced=%t", drained, forced)
	replacement.await(t, "inbox_redelivery")
	acknowledged(t, sub, 2)
	replacement.stop(t)
	if !strings.Contains(replacement.output(t), "audit_drained") {
		t.Fatal("replacement did not drain")
	}
	await(t, "all outstanding pulls to expire", func() bool {
		info, err := sub.Info(t.Context())
		check(t, err)
		return info.NumWaiting == 0
	})
	assertSQL(t, db, `SELECT (SELECT count(*)=2 FROM app.audit_entry) AND (SELECT count(*)=2 FROM app.inbox)`)
}

func next(t *testing.T, sub jetstream.Consumer, seq, attempt uint64) jetstream.Msg {
	t.Helper()
	msg, err := sub.Next(jetstream.FetchMaxWait(4 * time.Second))
	check(t, err)
	meta, err := msg.Metadata()
	check(t, err)
	if meta.Sequence.Stream != seq || meta.NumDelivered != attempt {
		t.Fatalf("expected delivery %d/%d, got %d/%d", seq, attempt, meta.Sequence.Stream, meta.NumDelivered)
	}
	return msg
}

func (l *lab) finalDelivery(t *testing.T, addr string, sub jetstream.Consumer, stream jetstream.Stream) {
	t.Helper()
	ctx := t.Context()
	request(ctx, addr, "281c5e74-88a5-4e84-a98c-f54585b07881", draftBody).expect(t, 201, "draftId")
	third := next(t, sub, 3, 1)
	request(ctx, addr, "f579ce5a-b923-403e-ad5e-d94b5ca81036", draftBody).expect(t, 201, "draftId")
	buffered := next(t, sub, 4, 1)
	check(t, third.Nak())
	check(t, next(t, sub, 3, 2).Nak())
	db := l.admin(t, "audit")
	release := barrier(t, db, "audit_entry", false)
	cfg := l.auditConfig(t, l.pg.Config("audit_worker"), broker.Subscriber)
	last := l.start(t, "audit", nil, "-f", cfg)
	blocked(t, db, "audit_worker", false)
	info, err := sub.Info(ctx)
	check(t, err)
	if info.Config.MaxDeliver != 3 || info.NumAckPending != info.Config.MaxAckPending || info.Delivered.Stream != 4 || !strings.Contains(last.output(t), "inbox_redelivery") {
		t.Fatal("expected the final delivery with both durable slots occupied")
	}
	last.kill(t)
	release()
	assertSQL(t, db, "SELECT NOT EXISTS(SELECT FROM app.inbox WHERE stream_sequence>=3) AND (SELECT count(*)=2 FROM app.audit_entry)")
	check(t, buffered.Nak())
	replacement := l.start(t, "audit", nil, "-f", cfg)
	replacement.await(t, "inbox_acknowledged")
	replacement.stop(t)
	assertSQL(t, db, "SELECT count(*)=1 FROM app.inbox i JOIN app.audit_entry USING(event_id,logical_consumer) WHERE i.stream_sequence=4")
	reconcile := l.start(t, "audit-reconcile", nil, "-f", l.auditConfig(t, l.pg.Config("audit_worker"), broker.Recovery), "-init", "-start", "1", "-window", "1ms")
	if err := reconcile.wait(t); err != nil {
		t.Fatalf("reconcile final attempt: %v\n%s", err, reconcile.output(t))
	}
	original, err := stream.GetMsg(ctx, 3)
	check(t, err)
	assertSQL(t, l.admin(t, "audit"), `SELECT count(*)=1 AND (SELECT count(*)=3 FROM app.audit_entry)
  FROM app.inbox_quarantine WHERE stream_sequence=3 AND original_payload=$1 AND event_id=$2 AND logical_consumer=$3`,
		original.Data, original.Header.Get("ce-id"), auditName)
}

func TestMessagingShutdown(t *testing.T) {
	t.Parallel()
	l := newLab(t)
	l.partialStartup(t)
	addr, _ := l.startOrders(t, l.pg.Config("orders_app"), nil)
	stream, err := l.connect(t, broker.Recovery).JS.Stream(t.Context(), "ORDERS")
	check(t, err)
	sub, err := l.connect(t, broker.Subscriber).JS.Consumer(t.Context(), "ORDERS", auditDurable)
	check(t, err)
	worker := l.drainBeforePublish(t, addr, stream)
	l.overlap(t, addr, sub)
	l.finalDelivery(t, addr, sub, stream)
	l.broker.Pause(t)
	check(t, worker.cmd.Process.Signal(syscall.SIGTERM))
	if err := worker.wait(t); err == nil {
		t.Fatalf("expected a controlled relay drain failure, got nil")
	} else if exitErr, ok := errors.AsType[*exec.ExitError](err); !ok || exitErr.ExitCode() != 1 {
		t.Fatalf("expected a controlled relay drain failure, got %v", err)
	}
	log := worker.output(t)
	if !strings.Contains(log, "orders worker failed jetstream_drain") || strings.Contains(log, "job_startup_failed") {
		t.Fatalf("wrong relay shutdown diagnostic: %s", log)
	}
	l.relayDrainTimeout(t, addr)
}

func (l *lab) relayDrainTimeout(t *testing.T, addr string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	db := l.admin(t, "orders")
	await(t, "previous orders_worker sessions to close", func() bool {
		return verified(t, db, "SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE datname='orders' AND usename='orders_worker')")
	})

	freshBroker := broker.Start(t)
	rawPubCfg := freshBroker.Config(broker.Publisher)
	parsedURL, err := url.Parse(rawPubCfg.URL)
	check(t, err)
	natsProxy := probe.StartCountingProxy(t, parsedURL.Host)
	proxiedJS := rawPubCfg
	proxiedJS.URL = "tls://" + natsProxy.Addr()

	cfgBytes, err := json.Marshal(relay.Config{
		Postgres:  l.pg.Config("orders_worker"),
		JetStream: proxiedJS,
	})
	check(t, err)
	cfgPath := filepath.Join(t.TempDir(), "drain-timeout.yaml")
	check(t, os.WriteFile(cfgPath, cfgBytes, 0o600))

	exe, err := os.Executable()
	check(t, err)
	baseEnv := slices.DeleteFunc(os.Environ(), func(entry string) bool {
		return strings.HasPrefix(entry, "PG")
	})

	enqueueJob := func(t *testing.T) int64 {
		t.Helper()
		request(ctx, addr, uuid.New().String(), draftBody).expect(t, 201, "draftId")
		var jobID int64
		check(t, db.QueryRow(ctx, `SELECT max(id) FROM app.river_job WHERE queue='publish' AND state='available'`).Scan(&jobID))
		return jobID
	}

	type subproc struct {
		cmd     *exec.Cmd
		stdin   io.WriteCloser
		stdout  probe.SyncBuffer
		stderr  probe.SyncBuffer
		done    chan struct{}
		waitErr error
	}
	spawn := func(mode, entered, returned string, withStdin bool) *subproc {
		t.Helper()
		cmd := exec.CommandContext(ctx, exe, "-test.run=^TestRelayDrainTimeoutSubprocess$")
		cmd.Env = slices.Concat(baseEnv, []string{
			"E2E_RELAY_DRAIN_MODE=" + mode, "E2E_RELAY_DRAIN_CFG=" + cfgPath, "E2E_RELAY_ENTERED_FILE=" + entered,
		})
		if returned != "" {
			cmd.Env = append(cmd.Env, "E2E_RELAY_RETURNED_FILE="+returned)
		}
		sp := &subproc{cmd: cmd, done: make(chan struct{})}
		if withStdin {
			var err error
			sp.stdin, err = cmd.StdinPipe()
			check(t, err)
		}
		cmd.Stdout = &sp.stdout
		cmd.Stderr = &sp.stderr
		check(t, cmd.Start())
		go func() { sp.waitErr = cmd.Wait(); close(sp.done) }()
		t.Cleanup(func() {
			if sp.stdin != nil {
				_ = sp.stdin.Close()
			}
			select {
			case <-sp.done:
			default:
				_ = cmd.Process.Kill()
				<-sp.done
			}
		})
		return sp
	}
	awaitFile := func(sp *subproc, path, desc string) {
		t.Helper()
		waitCtx, waitCancel := context.WithTimeout(ctx, 15*time.Second)
		defer waitCancel()
		exitedEarly := errors.New("subprocess exited early")
		pending := errors.New("marker file not ready")
		_, err := backoff.Retry(waitCtx, func() (struct{}, error) {
			if _, err := os.Stat(path); err == nil {
				return struct{}{}, nil
			}
			select {
			case <-sp.done:
				return struct{}{}, backoff.Permanent(exitedEarly)
			default:
				return struct{}{}, pending
			}
		}, backoff.WithBackOff(backoff.NewConstantBackOff(15*time.Millisecond)), backoff.WithMaxElapsedTime(0))
		if err == nil {
			return
		}
		if errors.Is(err, exitedEarly) {
			t.Fatalf("subprocess exited before %s: err=%v stdout=%q stderr=%q", desc, sp.waitErr, sp.stdout.String(), sp.stderr.String())
		}
		if sp.stdin != nil {
			_ = sp.stdin.Close()
		}
		_ = sp.cmd.Process.Kill()
		<-sp.done
		t.Fatalf("timed out waiting for %s; err=%v stdout=%q stderr=%q", desc, sp.waitErr, sp.stdout.String(), sp.stderr.String())
	}

	runJobID := enqueueJob(t)
	enteredRun, returnedRun := filepath.Join(t.TempDir(), "entered-run"), filepath.Join(t.TempDir(), "returned-run")
	runSub := spawn("run", enteredRun, returnedRun, true)
	awaitFile(runSub, enteredRun, "blocked publish entry")
	_, err = io.WriteString(runSub.stdin, "stop\n")
	check(t, err)
	awaitFile(runSub, returnedRun, "ErrDrainTimeout return")
	time.Sleep(150 * time.Millisecond)

	var pgOpen int
	check(t, db.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname = 'orders' AND usename = 'orders_worker'`).Scan(&pgOpen))
	natsOpen, _ := natsProxy.Stats()
	if pgOpen == 0 || natsOpen == 0 {
		t.Fatalf("resources closed under active handler on ErrDrainTimeout: pgOpen=%d natsOpen=%d", pgOpen, natsOpen)
	}
	check(t, runSub.stdin.Close())
	<-runSub.done
	if runSub.waitErr != nil {
		t.Fatalf("drain-timeout run subprocess failed: %v stdout=%q stderr=%q", runSub.waitErr, runSub.stdout.String(), runSub.stderr.String())
	}
	_, err = db.Exec(ctx, `UPDATE app.river_job SET state='discarded', finalized_at=now() WHERE id=$1`, runJobID)
	check(t, err)

	mainJobID := enqueueJob(t)
	enteredMain := filepath.Join(t.TempDir(), "entered-main")
	mainSub := spawn("main", enteredMain, "", false)
	awaitFile(mainSub, enteredMain, "Main blocked publish entry")
	check(t, mainSub.cmd.Process.Signal(syscall.SIGTERM))
	<-mainSub.done
	exitErr, hasExit := errors.AsType[*exec.ExitError](mainSub.waitErr)
	if !hasExit || exitErr.ExitCode() != 1 || mainSub.stderr.String() != "orders relay failed job_drain_timeout\n" {
		t.Fatalf("Main drain timeout got err=%v stderr=%q stdout=%q", mainSub.waitErr, mainSub.stderr.String(), mainSub.stdout.String())
	}
	_, err = db.Exec(ctx, `UPDATE app.river_job SET state='discarded', finalized_at=now() WHERE id=$1`, mainJobID)
	check(t, err)
}

type draftExpiryArgs struct{}

func (draftExpiryArgs) Kind() string { return "order_draft_expiry_v1" }

func TestRelayDrainTimeoutSubprocess(t *testing.T) {
	mode := os.Getenv("E2E_RELAY_DRAIN_MODE")
	if mode == "" {
		return
	}
	cfgPath := os.Getenv("E2E_RELAY_DRAIN_CFG")
	enteredFile := os.Getenv("E2E_RELAY_ENTERED_FILE")
	returnedFile := os.Getenv("E2E_RELAY_RETURNED_FILE")

	r := relay.Runner{
		Owner:       "orders",
		ServiceName: "orders-relay",
		CheckAccess: func(ctx context.Context, pool *pgxpool.Pool) error {
			_, err := pool.Exec(ctx, "SELECT 1")
			return err
		},
		Authorize: func(context.Context, *pgxpool.Pool, int64, outbox.PublishEventV1) error {
			return nil
		},
		Register: func(w *relay.Worker) *jobs.Registry {
			w.Publish = func(context.Context, string, *nats.Msg) (*jetstream.PubAck, error) {
				if err := os.WriteFile(enteredFile, []byte("entered\n"), 0o600); err != nil {
					return nil, err
				}
				select {}
			}
			reg := jobs.NewRegistry()
			reg.SetStopBudget(150*time.Millisecond, 350*time.Millisecond)
			jobs.Register(reg, outbox.Queue, 1, w)
			jobs.RegisterMaintenance[draftExpiryArgs](reg)
			return reg
		},
	}

	switch mode {
	case "main":
		origArgs := os.Args
		t.Cleanup(func() { os.Args = origArgs })
		os.Args = []string{"orders-relay", "-f", cfgPath}
		r.Main(cfgPath)
	case "run":
		var cfg relay.Config
		if err := local.LoadWithOptional(cfgPath, &cfg); err != nil {
			t.Fatal(err)
		}
		runCtx, stopRun := context.WithCancel(t.Context())
		defer stopRun()
		allowExit := make(chan struct{})
		go func() {
			buf := make([]byte, 64)
			_, _ = os.Stdin.Read(buf)
			stopRun()
			_, _ = io.Copy(io.Discard, os.Stdin)
			close(allowExit)
		}()
		err := r.Run(runCtx, cfg)
		if !errors.Is(err, jobs.ErrDrainTimeout) {
			t.Fatalf("Run returned %v, want jobs.ErrDrainTimeout", err)
		}
		if err := os.WriteFile(returnedFile, []byte("returned\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		<-allowExit
	}
}
