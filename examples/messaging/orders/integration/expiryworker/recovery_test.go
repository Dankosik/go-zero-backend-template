//go:build integration

package expiryworker_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/zeromicro/go-zero/core/logx/logtest"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/examples/messaging/orders/internal/expiryworker"
	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/pgtest"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func rollback(t *testing.T, tx pgx.Tx) {
	t.Helper()
	if err := tx.Rollback(t.Context()); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		t.Error(err)
	}
}

func workerPool(t *testing.T, cfg postgres.Config) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "orders", cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func runChild(t *testing.T, cfg postgres.Config) {
	t.Helper()
	ctx, stop := local.WorkerContext(4 * time.Second)
	defer stop()
	pool := workerPool(t, cfg)
	r := jobs.NewRegistry()
	jobs.Register(r, "default", 2, &claimant{Worker: &expiryworker.Worker{Pool: pool}})
	err := jobs.Run(ctx, pool, r)
	if errors.Is(err, jobs.ErrDrainTimeout) {
		os.Exit(42) //nolint:gocritic // exitAfterDefer: child exits immediately on drain timeout without closing stuck pool
	}
	check(t, err)
}

type claimant struct {
	*expiryworker.Worker
}

func (w *claimant) Middleware(job *rivertype.JobRow) []rivertype.WorkerMiddleware {
	if job.MaxAttempts != 1 {
		return nil
	}
	return []rivertype.WorkerMiddleware{river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, _ func(context.Context) error) error {
		conn, err := w.Pool.Acquire(ctx)
		if err != nil {
			return err
		}
		defer conn.Release()
		if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock(928)"); err != nil {
			return err
		}
		if os.Getenv("EXPIRY_UNCOOPERATIVE") == "1" {
			select {}
		}
		<-ctx.Done()
		return ctx.Err()
	})}
}

type lab struct {
	c      *pgtest.Cluster
	db     *pgx.Conn
	app    *pgxpool.Pool
	client *river.Client[pgx.Tx]
	args   expiry.DraftExpiryCheck
}

func (l *lab) child(t *testing.T) *exec.Cmd {
	t.Helper()
	cfg, err := json.Marshal(l.c.Config("orders_worker"))
	check(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestBrokerlessExpiryRecovery$")
	cmd.Env = append(os.Environ(), "EXPIRY_WORKER="+string(cfg))
	cmd.Stderr, cmd.Stdout = os.Stderr, os.Stdout
	check(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	return cmd
}

func (l *lab) save(t *testing.T, due time.Time, commit bool) {
	t.Helper()
	ctx := t.Context()
	tx, err := l.app.Begin(ctx)
	check(t, err)
	defer rollback(t, tx)
	err = tx.QueryRow(ctx, `INSERT INTO app.order_draft
		(tenant_id,draft_id,principal_id,product_id,quantity,amount_minor,currency,offer_revision,revision,expires_at)
		VALUES ($1,$2,$1,$2,1,100,'USD',1,$3,$4) RETURNING expires_at`,
		l.args.TenantID, l.args.DraftID, l.args.Revision, due).Scan(&due)
	check(t, err)
	check(t, expiry.Schedule(ctx, tx, l.client, l.args, due))
	if commit {
		check(t, tx.Commit(ctx))
	} else {
		check(t, tx.Rollback(ctx))
	}
}

func (l *lab) await(t *testing.T, sql string, args ...any) {
	t.Helper()
	pgtest.AwaitSQL(t, l.db, 30*time.Second, 10*time.Millisecond, sql, args...)
}

func (l *lab) assert(t *testing.T, sql string, args ...any) {
	t.Helper()
	var ok bool
	check(t, l.db.QueryRow(t.Context(), sql, args...).Scan(&ok))
	if !ok {
		t.Fatalf("condition failed: %s", sql)
	}
}

func TestBrokerlessExpiryRecovery(t *testing.T) {
	if raw := os.Getenv("EXPIRY_WORKER"); raw != "" {
		var cfg postgres.Config
		check(t, json.Unmarshal([]byte(raw), &cfg))
		runChild(t, cfg)
		return
	}
	c := pgtest.Start(t)
	c.Provision(t, "../..", "orders", "app,worker")
	db, err := pgx.Connect(t.Context(), c.AdminDSN("orders"))
	check(t, err)
	defer db.Close(t.Context())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	app, err := postgres.NewPool(ctx, "orders", c.Config("orders_app"))
	check(t, err)
	defer app.Close()
	client, err := enqueue.NewInserter()
	check(t, err)
	l := &lab{c: c, db: db, app: app, client: client}
	raw, err := os.ReadFile("../../../../../tests/compatibility/jobs/order_draft_expiry_v1.json")
	check(t, err)
	check(t, json.Unmarshal(raw, &l.args))
	for _, tc := range []struct {
		name string
		run  func(*testing.T)
	}{
		{"rollback_and_restart", l.restart},
		{"extension", func(t *testing.T) { l.obsolete(t, false) }},
		{"cancellation", func(t *testing.T) { l.obsolete(t, true) }},
		{"early_wakeup", l.early},
		{"missing_successor", l.uncovered},
		{"completion_rejected", l.rejected},
		{"partial_registry", l.partial},
		{"lost_completion_reply", func(t *testing.T) { l.lostCompletion(t, false) }},
		{"cancelled_completion_reply", func(t *testing.T) { l.lostCompletion(t, true) }},
		{"leader_turnover_and_cleanup", l.turnover},
		{"drain_and_overlap", l.drain},
		{"forced_exit", l.forced},
		{"job_cancel_redaction", l.jobCancelRedaction},
		{"panic_redaction", l.panicRedaction},
	} {
		_, err := db.Exec(t.Context(), "TRUNCATE app.order_draft, app.request_receipt, app.river_job, app.river_leader CASCADE")
		check(t, err)
		t.Run(tc.name, tc.run)
	}
}

func killWorker(t *testing.T, child *exec.Cmd) {
	t.Helper()
	check(t, child.Process.Kill())
	err := child.Wait()
	if status, ok := child.ProcessState.Sys().(syscall.WaitStatus); err == nil || !ok || status.Signal() != syscall.SIGKILL {
		t.Fatalf("worker did not exit on SIGKILL: %v", err)
	}
}

func (l *lab) restart(t *testing.T) {
	l.save(t, time.Now(), false)
	l.assert(t, `SELECT NOT EXISTS(SELECT FROM app.order_draft) AND NOT EXISTS(SELECT FROM app.river_job)`)
	l.save(t, time.Now().Add(3*time.Second), true)
	l.assert(t, `SELECT count(*)=1 FROM app.river_job j JOIN app.order_draft d ON d.expires_at=j.scheduled_at
		WHERE j.state='scheduled' AND j.kind='order_draft_expiry_v1' AND d.status='draft' AND d.revision=4`)
	var startedAt time.Time
	check(t, l.db.QueryRow(t.Context(), `SELECT clock_timestamp()`).Scan(&startedAt))
	first := l.child(t)
	l.await(t, `SELECT EXISTS(SELECT FROM app.river_leader) AND EXISTS(SELECT FROM app.river_queue WHERE updated_at>=$1)`, startedAt)
	var leader string
	var jobID int64
	var deadline time.Time
	check(t, l.db.QueryRow(t.Context(), `SELECT leader_id, id, scheduled_at FROM app.river_leader CROSS JOIN app.river_job`).
		Scan(&leader, &jobID, &deadline))
	killWorker(t, first)
	l.assert(t, `SELECT count(*)=1 FROM app.river_job j JOIN app.order_draft d ON d.expires_at=j.scheduled_at
		WHERE j.id=$1 AND j.state='scheduled' AND j.attempt=0 AND d.status='draft' AND d.revision=4
		AND d.expires_at=$2 AND d.expires_at>clock_timestamp()`, jobID, deadline)
	l.await(t, `SELECT expires_at<=now() FROM app.order_draft`)
	second := l.child(t)
	l.await(t, `SELECT count(*)=1 FROM app.river_job j CROSS JOIN app.river_leader l
		WHERE j.id=$1 AND j.state='completed' AND j.attempt=1 AND j.scheduled_at=$2
		AND l.leader_id<>$3 AND l.leader_id=j.attempted_by[1] AND l.expires_at>now()`, jobID, deadline, leader)
	check(t, second.Process.Signal(syscall.SIGTERM))
	check(t, second.Wait())
	l.assert(t, `SELECT status='expired' AND revision=5 AND expires_at=$1 FROM app.order_draft`, deadline)
}

func (l *lab) start(t *testing.T, worker river.Worker[expiry.DraftExpiryCheck]) context.CancelFunc {
	t.Helper()
	pool := workerPool(t, l.c.Config("orders_worker"))
	if worker == nil {
		worker = &expiryworker.Worker{Pool: pool}
	}
	r := jobs.NewRegistry()
	jobs.Register(r, "default", 1, worker)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- jobs.Run(ctx, pool, r) }()
	t.Cleanup(func() {
		cancel()
		check(t, <-done)
	})
	return cancel
}

func (l *lab) obsolete(t *testing.T, cancelled bool) {
	record := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(record))
	t.Cleanup(func() { check(t, provider.Shutdown(context.Background())) })
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() { otel.SetTracerProvider(previous) })
	var extension trace.SpanID
	if !cancelled {
		t.Cleanup(func() {
			for _, span := range record.Ended() {
				if span.Name() == "order.expiry" && !span.Parent().IsValid() && len(span.Links()) == 1 &&
					span.Links()[0].SpanContext.SpanID() == extension {
					return
				}
			}
			t.Error("delayed expiry did not link back to the extension")
		})
	}
	if cancelled {
		l.save(t, time.Now().Add(time.Minute), true)
		l.exec(t, "UPDATE app.river_job SET scheduled_at=now()")
	} else {
		l.save(t, time.Now().Add(-time.Minute), true)
	}
	worker := &expiryworker.Worker{Pool: workerPool(t, l.c.Config("orders_worker"))}
	claimed, resume := make(chan struct{}), make(chan struct{})
	l.start(t, river.WorkFunc(func(ctx context.Context, job *river.Job[expiry.DraftExpiryCheck]) error {
		if job.Args.Revision == 4 && job.Attempt == 1 {
			close(claimed)
			select {
			case <-resume:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return worker.Work(ctx, job)
	}))
	select {
	case <-claimed:
	case <-time.After(10 * time.Second):
		t.Fatal("revision 4 was not claimed")
	}
	ctx := t.Context()
	if cancelled {
		store := repository.Store{Pool: l.app}
		got, _, err := store.Cancel(ctx, repository.CancelRequest{
			TenantID:    l.args.TenantID,
			PrincipalID: l.args.TenantID,
			Key:         uuid.New().String(),
			Intent: repository.CancelIntent{
				DraftID:          l.args.DraftID,
				ExpectedRevision: l.args.Revision,
			},
			CanOrder: func(id uuid.UUID) bool { return id.String() == l.args.DraftID },
		})
		check(t, err)
		if got.Status != "cancelled" || got.Revision != l.args.Revision+1 {
			t.Fatalf("unexpected cancel response %+v", got)
		}
		l.exec(t, `UPDATE app.order_draft SET expires_at=now()-interval '1 second' WHERE draft_id=$1`, l.args.DraftID)
	} else {
		tx, err := l.app.Begin(ctx)
		check(t, err)
		defer rollback(t, tx)
		ctx, span := provider.Tracer("orders").Start(ctx, "extend")
		extension = span.SpanContext().SpanID()
		check(t, expiry.Extend(ctx, tx, l.client, l.args, time.Now().Add(2*time.Second)))
		span.End()
		check(t, tx.Commit(ctx))
	}
	close(resume)
	l.await(t, `SELECT state='completed' AND attempt=1 FROM app.river_job WHERE args->>'revision'='4'`)
	if cancelled {
		l.assert(t, `SELECT status='cancelled' AND revision=5 FROM app.order_draft`)
		return
	}
	l.assert(t, `SELECT count(*)=1 FROM app.order_draft d JOIN app.river_job j ON d.expires_at=j.scheduled_at
		WHERE d.status='draft' AND d.revision=5 AND j.args->>'revision'='5'`)
	l.await(t, `SELECT count(*)=2 FROM app.river_job WHERE state='completed'`)
	l.assert(t, `SELECT status='expired' AND revision=6 AND now()>=expires_at FROM app.order_draft`)
}

func (l *lab) early(t *testing.T) {
	l.save(t, time.Now().Add(time.Hour), true)
	l.exec(t, "UPDATE app.river_job SET scheduled_at=now()")
	l.start(t, nil)
	l.await(t, `SELECT count(*)=1 FROM app.river_job WHERE state='completed'`)
	l.assert(t, `SELECT count(*)=1 FROM app.order_draft d JOIN app.river_job j ON d.expires_at=j.scheduled_at
		WHERE d.status='draft' AND d.revision=4 AND j.state='scheduled' AND j.args->>'revision'='4'`)
}

func (l *lab) uncovered(t *testing.T) {
	l.save(t, time.Now().Add(-time.Minute), true)
	l.exec(t, "UPDATE app.order_draft SET revision=5; UPDATE app.river_job SET max_attempts=1")
	l.exec(t, `INSERT INTO app.river_job (kind, queue, args, max_attempts, state, scheduled_at)
		SELECT kind, queue, args || '{"revision":5,"other":true}'::jsonb, max_attempts, 'scheduled', now()+interval '1 hour'
		FROM app.river_job`)
	l.start(t, nil)
	l.await(t, `SELECT state='discarded' FROM app.river_job WHERE args->>'revision'='4'`)
	l.assert(t, `SELECT status='draft' AND revision=5 FROM app.order_draft`)
}

func (l *lab) rejected(t *testing.T) {
	l.save(t, time.Now().Add(-time.Minute), true)
	l.exec(t, `UPDATE app.river_job SET max_attempts=1;
		CREATE FUNCTION app.reject_expiry() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			NEW.state := 'discarded';
			RETURN NEW;
		END;
		$$;
		CREATE TRIGGER reject_expiry BEFORE UPDATE ON app.river_job
			FOR EACH ROW WHEN (NEW.state='completed') EXECUTE FUNCTION app.reject_expiry()`)
	l.start(t, nil)
	l.await(t, `SELECT state='discarded' FROM app.river_job`)
	l.assert(t, `SELECT status='draft' AND revision=4 FROM app.order_draft`)
	l.exec(t, `DROP TRIGGER reject_expiry ON app.river_job; DROP FUNCTION app.reject_expiry()`)
}

type restoredCheck expiry.DraftExpiryCheck

func (restoredCheck) Kind() string          { return "other_v3" }
func (restoredCheck) KindAliases() []string { return []string{"other_v2"} }

func (l *lab) partial(t *testing.T) {
	l.save(t, time.Now().Add(-time.Minute), true)
	l.exec(t, `UPDATE app.river_job SET kind='other_v2', queue='other',
		state='running', attempt=1, attempted_at=now()-interval '2 hours'`)
	pool := workerPool(t, l.c.Config("orders_worker"))
	r := jobs.NewRegistry()
	jobs.Register(r, "default", 1, &expiryworker.Worker{Pool: pool})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := jobs.Run(ctx, pool, r); !errors.Is(err, jobs.ErrUnknownKind) {
		t.Fatalf("partial registry returned %v", err)
	}
	l.assert(t, `SELECT state='running' AND attempt=1 AND NOT EXISTS (SELECT FROM app.river_leader) FROM app.river_job`)
	jobs.RegisterMaintenance[restoredCheck](r)
	run, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- jobs.Run(run, pool, r) }()
	defer func() {
		stop()
		check(t, <-done)
	}()
	l.await(t, `SELECT state='available' AND attempt=1 AND kind='other_v2' AND queue='other'
		AND finalized_at IS NULL AND cardinality(errors)=1 FROM app.river_job`)
}

func (l *lab) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	_, err := l.db.Exec(t.Context(), sql, args...)
	check(t, err)
}

func (l *lab) blockCommit(t *testing.T) {
	t.Helper()
	l.exec(t, `CREATE FUNCTION app.hold_expiry() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM set_config('lock_timeout','2s',true);
			PERFORM pg_advisory_xact_lock(929);
			RETURN NEW;
		END;
		$$;
		CREATE CONSTRAINT TRIGGER hold_expiry AFTER UPDATE ON app.order_draft
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.hold_expiry();
		SELECT pg_advisory_lock(929)`)
}

const waitingCommit = `SELECT EXISTS (SELECT FROM pg_stat_activity WHERE usename='orders_worker'
	AND lower(query)='commit' AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`

func (l *lab) unblock(t *testing.T) {
	t.Helper()
	l.assert(t, `SELECT pg_advisory_unlock(929)`)
	l.exec(t, `DROP TRIGGER hold_expiry ON app.order_draft; DROP FUNCTION app.hold_expiry()`)
}

func (l *lab) lostCompletion(t *testing.T, stopWorker bool) {
	l.save(t, time.Now().Add(-time.Minute), true)
	l.blockCommit(t)
	gate := l.c.Gate(t, "orders_worker")
	pool := workerPool(t, gate.Config)
	worker := &expiryworker.Worker{Pool: pool}
	returned := make(chan error, 1)
	stop := l.start(t, river.WorkFunc(func(ctx context.Context, job *river.Job[expiry.DraftExpiryCheck]) error {
		err := worker.Work(ctx, job)
		returned <- err
		return err
	}))
	defer gate.Release()
	l.await(t, waitingCommit)
	gate.Hold()
	l.unblock(t)
	gate.Wait(t)
	l.assert(t, `SELECT status='expired' AND revision=5 AND (SELECT state='completed' FROM app.river_job)
		FROM app.order_draft`)
	if stopWorker {
		stop()
		gate.Wait(t)
		gate.Release()
	} else {
		gate.Drop()
	}
	select {
	case err := <-returned:
		if stopWorker {
			check(t, err)
		} else if err == nil {
			t.Fatal("completion reported without reply or a working connection for reconciliation")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker never returned after lost commit reply")
	}
}

func (l *lab) turnover(t *testing.T) {
	l.save(t, time.Now().Add(-time.Minute), true)
	l.exec(t, "UPDATE app.river_job SET max_attempts=1")
	first := l.child(t)
	l.await(t, `SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory' AND objid=928 AND granted)`)
	l.assert(t, `SELECT state='running' AND attempt=1 AND (SELECT leader_id FROM app.river_leader)=attempted_by[1]
		FROM app.river_job`)
	l.blockCommit(t)
	other := *l
	other.args.DraftID = "20000000-0000-4000-8000-000000000003"
	other.save(t, time.Now().Add(-time.Minute), true)
	l.await(t, waitingCommit)
	killWorker(t, first)
	l.await(t, "SELECT NOT ("+waitingCommit+")")
	l.unblock(t)
	l.assert(t, `SELECT count(*)=2 AND bool_and(status='draft' AND revision=4) FROM app.order_draft`)
	l.assert(t, `SELECT count(*)=2 AND bool_and(state='running' AND attempt=1) FROM app.river_job`)
	l.exec(t, "UPDATE app.river_job SET attempted_at=now()-interval '2 minutes'")
	other.args.DraftID = "20000000-0000-4000-8000-000000000004"
	other.save(t, time.Now().Add(-time.Minute), true)
	l.assert(t, "SELECT count(*)=1 FROM app.river_job WHERE state='scheduled'")
	second := l.child(t)
	l.await(t, `SELECT count(*)=1 FROM app.river_job WHERE state='discarded' AND attempt=1
		AND max_attempts=1 AND attempted_by[1]<>(SELECT leader_id FROM app.river_leader)`)
	l.await(t, `SELECT count(*)=2 AND max(attempt)=2 AND min(attempt)=1 FROM app.river_job WHERE state='completed'`)
	l.assert(t, `SELECT count(*)=2 FROM app.order_draft WHERE status='expired' AND revision=5`)
	l.assert(t, `SELECT status='draft' AND revision=4 FROM app.order_draft WHERE draft_id=$1`, l.args.DraftID)
	check(t, second.Process.Signal(syscall.SIGTERM))
	check(t, second.Wait())
	pool := workerPool(t, l.c.Config("orders_worker"))
	ctx := t.Context()
	tx, err := pool.Begin(ctx)
	check(t, err)
	defer rollback(t, tx)
	insert, err := l.client.InsertTx(ctx, tx, other.args, &river.InsertOpts{ScheduledAt: time.Now().Add(time.Hour)})
	check(t, err)
	_, err = l.client.JobCancelTx(ctx, tx, insert.Job.ID)
	check(t, err)
	check(t, tx.Commit(ctx))
	l.exec(t, "UPDATE app.river_job SET finalized_at=now()-interval '30 days'")
	l.assert(t, "SELECT count(*)=4 FROM app.river_job WHERE finalized_at IS NOT NULL")
	l.start(t, nil)
	l.await(t, "SELECT NOT EXISTS(SELECT FROM app.river_job WHERE state='completed')")
	l.assert(t, `SELECT count(*)=2 AND bool_or(state='cancelled') AND bool_or(state='discarded') FROM app.river_job`)
}

func (l *lab) drain(t *testing.T) {
	l.save(t, time.Now().Add(-time.Minute), true)
	l.exec(t, "UPDATE app.river_job SET max_attempts=1")
	cfg := l.c.Config("orders_worker")
	cfg.MaxConns = 1
	worker := &expiryworker.Worker{Pool: workerPool(t, cfg)}
	held, err := worker.Pool.Acquire(t.Context())
	check(t, err)
	defer held.Release()
	started, cancelled := make(chan struct{}), make(chan struct{})
	stop := l.start(t, river.WorkFunc(func(ctx context.Context, job *river.Job[expiry.DraftExpiryCheck]) error {
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > 10*time.Second {
			t.Error("attempt started without a bounded deadline")
		}
		if job.Args != l.args || job.Attempt != 1 {
			t.Error("late admission to draining worker")
			return context.Canceled
		}
		close(started)
		err := worker.Work(ctx, job)
		close(cancelled)
		return err
	}))
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("first attempt never started")
	}
	stop()
	other := *l
	other.args.DraftID = "20000000-0000-4000-8000-000000000003"
	other.save(t, time.Now().Add(-time.Minute), true)
	l.start(t, nil)
	select {
	case <-cancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("worker never received cancellation")
	}
	l.await(t, `SELECT count(*)=2 FROM app.river_job WHERE finalized_at IS NOT NULL`)
	l.assert(t, `SELECT bool_and(state='completed' AND attempt=1 AND coalesce(cardinality(errors),0)=0)
		AND max(cardinality(attempted_by))=2 FROM app.river_job`)
	l.assert(t, `SELECT count(*)=2 FROM app.order_draft WHERE status='expired' AND revision=5`)
}

func (l *lab) forced(t *testing.T) {
	t.Setenv("EXPIRY_UNCOOPERATIVE", "1")
	l.save(t, time.Now().Add(-time.Minute), true)
	l.exec(t, "UPDATE app.river_job SET max_attempts=1")
	first := l.child(t)
	l.await(t, `SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory' AND objid=928 AND granted)`)
	check(t, first.Process.Signal(syscall.SIGTERM))
	if err := first.Wait(); err == nil || first.ProcessState.ExitCode() != 42 {
		t.Fatalf("worker failed to report the drain timeout: %v", err)
	}
	l.assert(t, `SELECT state='running' AND attempt=1 AND (SELECT status='draft' FROM app.order_draft) FROM app.river_job`)
}

func expectAttempt(t *testing.T, outcome, reason string) {
	t.Helper()
	log := logtest.NewCollector(t)
	local.InstallSafeLogger()
	t.Cleanup(func() {
		records := log.String()
		if strings.Contains(records, "EXPIRY_SECRET_MARKER") {
			t.Fatal("private worker failure leaked into the log")
		}
		attempts := 0
		for line := range strings.Lines(records) {
			var entry struct {
				Content string `json:"content"`
				Level   string `json:"level"`
				Outcome string `json:"outcome"`
				Reason  string `json:"reason"`
			}
			check(t, json.Unmarshal([]byte(line), &entry))
			if entry.Level == "stat" {
				continue
			}
			if entry.Content != "river attempt" || entry.Outcome != outcome || entry.Reason != reason {
				t.Fatalf("expected a sanitized %s attempt with reason %s", outcome, reason)
			}
			attempts++
		}
		if attempts != 1 {
			t.Errorf("expected one attempt, got %d", attempts)
		}
	})
}

func (l *lab) jobCancelRedaction(t *testing.T) {
	private := errors.New("EXPIRY_SECRET_MARKER")
	cancel := river.JobCancel(private)
	for _, tc := range []struct {
		name                        string
		err                         error
		state, outcome, storedError string
	}{
		{"plain", cancel, "cancelled", "cancelled", "JobCancelError: job_failed"},
		{"wrapped", fmt.Errorf("EXPIRY_SECRET_MARKER: %w", cancel), "cancelled", "cancelled", "JobCancelError: job_failed"},
		{"joined", errors.Join(cancel, private), "discarded", "failed", "job_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l.exec(t, "TRUNCATE app.order_draft, app.river_job, app.river_leader CASCADE")
			l.save(t, time.Now().Add(-time.Minute), true)
			l.exec(t, "UPDATE app.river_job SET max_attempts=1")
			expectAttempt(t, tc.outcome, "job_failed")
			l.start(t, river.WorkFunc(func(context.Context, *river.Job[expiry.DraftExpiryCheck]) error { return tc.err }))
			l.await(t, `SELECT coalesce(cardinality(errors),0)>0 FROM app.river_job`)
			var ok bool
			check(t, l.db.QueryRow(t.Context(), `SELECT state=$1 AND attempt=1 AND cardinality(errors)=1
				AND errors[1]->>'error'=$2 AND errors::text NOT LIKE '%EXPIRY_SECRET_MARKER%'
				FROM app.river_job`, tc.state, tc.storedError).Scan(&ok))
			if !ok {
				t.Fatalf("expected one sanitized %s attempt in River", tc.state)
			}
		})
	}
}

func (l *lab) panicRedaction(t *testing.T) {
	expectAttempt(t, "panic", "job_panic")
	l.save(t, time.Now().Add(-time.Minute), true)
	l.exec(t, "UPDATE app.river_job SET max_attempts=1")
	l.start(t, river.WorkFunc(func(context.Context, *river.Job[expiry.DraftExpiryCheck]) error {
		panic("EXPIRY_SECRET_MARKER")
	}))
	l.await(t, `SELECT state='discarded' FROM app.river_job`)
	l.assert(t, `SELECT attempt=1 AND cardinality(errors)=1 AND errors[1]->>'error'='job_panic' AND errors::text NOT LIKE '%EXPIRY_SECRET_MARKER%' FROM app.river_job`)
}
