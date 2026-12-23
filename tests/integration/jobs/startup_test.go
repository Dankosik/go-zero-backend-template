//go:build integration

package jobs_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"go.yaml.in/yaml/v2"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

const (
	ordersRoot = "../../../examples/messaging/orders"
	testQueue  = "startup_test"
)

type startupJobArgs struct {
	Token string `json:"token"`
}

func (startupJobArgs) Kind() string { return "jobs_startup_test_v1" }

type failingValidateWorker struct {
	river.WorkerDefaults[startupJobArgs]
}

func (*failingValidateWorker) ValidateWorker() error { return errors.New("broken wiring") }
func (*failingValidateWorker) Work(context.Context, *river.Job[startupJobArgs]) error {
	return nil
}

type pingHoldTracer struct {
	armed   atomic.Bool
	reached chan struct{}
	once    sync.Once
}

func (tr *pingHoldTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if tr.armed.Load() && strings.TrimSpace(data.SQL) == "SELECT 1" {
		tr.once.Do(func() { close(tr.reached) })
		<-ctx.Done()
	}
	return ctx
}

func (*pingHoldTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func adminConn(t *testing.T, c *pgtest.Cluster) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), c.AdminDSN("orders"))
	check(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func warmedUnlockedWorkerPool(t *testing.T, c *pgtest.Cluster) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(c.DSN("orders_worker"))
	check(t, err)
	cfg.MaxConns = 8
	cfg.ConnConfig.RuntimeParams["search_path"] = "app, pg_temp"
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	check(t, pool.Ping(ctx))
	if pool.Stat().TotalConns() < 1 {
		t.Fatal("worker pool was not warmed")
	}
	return pool
}

func warmedRuntimeWorkerPool(t *testing.T, cfg postgres.Config) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "orders", cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	check(t, pool.Ping(ctx))
	if pool.Stat().TotalConns() < 1 {
		t.Fatal("runtime worker pool was not warmed")
	}
	return pool
}

func lockTableExclusive(t *testing.T, c *pgtest.Cluster, table string) func() {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), c.AdminDSN("orders"))
	check(t, err)
	tx, err := conn.Begin(t.Context())
	check(t, err)
	_, err = tx.Exec(t.Context(), "LOCK TABLE "+table+" IN ACCESS EXCLUSIVE MODE")
	check(t, err)
	var once sync.Once
	release := func() {
		once.Do(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = tx.Rollback(ctx)
			_ = conn.Close(ctx)
		})
	}
	t.Cleanup(release)
	return release
}

func newStartupRegistry(ran *atomic.Int32) *jobs.Registry {
	r := jobs.NewRegistry()
	jobs.Register(r, testQueue, 1, river.WorkFunc(func(_ context.Context, _ *river.Job[startupJobArgs]) error {
		if ran != nil {
			ran.Add(1)
		}
		return nil
	}))
	return r
}

func awaitWorkerSessionsClosed(t *testing.T, db *pgx.Conn) {
	t.Helper()
	pgtest.AwaitSQL(t, db, 5*time.Second, 20*time.Millisecond,
		`SELECT NOT EXISTS (SELECT FROM pg_stat_activity WHERE datname='orders' AND usename='orders_worker')`)
}

func awaitPoolIdle(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for pool.Stat().AcquiredConns() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("pool retained %d acquired conns", pool.Stat().AcquiredConns())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func assertNoLeader(t *testing.T, db *pgx.Conn) {
	t.Helper()
	var exists bool
	check(t, db.QueryRow(t.Context(), `SELECT EXISTS (SELECT FROM app.river_leader)`).Scan(&exists))
	if exists {
		t.Fatal("expected app.river_leader to be empty")
	}
}

func TestJobsMainStartupSubprocess(t *testing.T) {
	mode := os.Getenv("JOBS_STARTUP_SUBPROCESS")
	if mode == "" {
		return
	}
	cfgPath := os.Getenv("JOBS_STARTUP_CONFIG")
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })
	flag.CommandLine = flag.NewFlagSet("jobs-startup-subprocess", flag.ExitOnError)
	os.Args = []string{"jobs-startup-subprocess", "-f", cfgPath}
	jobs.Main("orders", cfgPath, func(ctx context.Context, pool *pgxpool.Pool) error {
		if mode == "block" {
			conns := make([]*pgxpool.Conn, 0, 4)
			for range 4 {
				conn, err := pool.Acquire(ctx)
				if err != nil {
					for _, held := range conns {
						held.Release()
					}
					return err
				}
				if _, err := conn.Exec(ctx, "SET lock_timeout = '10s'; SET statement_timeout = '10s'"); err != nil {
					conn.Release()
					for _, held := range conns {
						held.Release()
					}
					return err
				}
				conns = append(conns, conn)
			}
			for _, held := range conns {
				held.Release()
			}
			_, _ = fmt.Fprintln(os.Stdout, "WARMED")
			reader := bufio.NewReader(os.Stdin)
			_, _ = reader.ReadString('\n')
		}
		return jobs.Run(ctx, pool, newStartupRegistry(nil))
	})
}

func TestRiverStartupInterruptionAndCleanup(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, ordersRoot, "orders", "app,worker")
	db := adminConn(t, c)

	t.Run("pre_canceled_and_pre_expired", func(t *testing.T) {
		pool := warmedUnlockedWorkerPool(t, c)
		reg := newStartupRegistry(nil)

		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		err := jobs.Run(canceled, pool, reg)
		if !errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || jobs.StartupReason(err) != "startup_canceled" {
			t.Fatalf("pre-canceled Run = %v (reason=%q), want context.Canceled/startup_canceled", err, jobs.StartupReason(err))
		}
		if pool.Stat().AcquiredConns() != 0 {
			t.Fatalf("acquired conns after pre-canceled Run = %d", pool.Stat().AcquiredConns())
		}
		assertNoLeader(t, db)

		expired, expireCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer expireCancel()
		err = jobs.Run(expired, pool, reg)
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || jobs.StartupReason(err) != "startup_timeout" {
			t.Fatalf("pre-expired Run = %v (reason=%q), want context.DeadlineExceeded/startup_timeout", err, jobs.StartupReason(err))
		}
		if pool.Stat().AcquiredConns() != 0 {
			t.Fatalf("acquired conns after pre-expired Run = %d", pool.Stat().AcquiredConns())
		}
		assertNoLeader(t, db)
	})

	t.Run("retained_kind_canceled", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		pool := warmedUnlockedWorkerPool(t, c)
		release := lockTableExclusive(t, c, "app.river_job")
		defer release()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- jobs.Run(ctx, pool, newStartupRegistry(nil)) }()

		pgtest.AwaitSQL(t, db, 5*time.Second, 10*time.Millisecond, `SELECT EXISTS (
			SELECT FROM pg_stat_activity
			WHERE datname='orders' AND usename='orders_worker'
			  AND state='active' AND wait_event_type='Lock'
			  AND query LIKE '%app.river_job%'
		) AND NOT EXISTS (SELECT FROM app.river_leader)`)

		cancelAt := time.Now()
		cancel()
		var runErr error
		select {
		case runErr = <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("Run did not return after cancellation during retained-kind query")
		}
		if elapsed := time.Since(cancelAt); elapsed >= 2*time.Second {
			t.Fatalf("retained-kind cancel took %v", elapsed)
		}
		if !errors.Is(runErr, context.Canceled) || errors.Is(runErr, context.DeadlineExceeded) || jobs.StartupReason(runErr) != "startup_canceled" {
			t.Fatalf("retained-kind cancel Run = %v (reason=%q), want context.Canceled/startup_canceled", runErr, jobs.StartupReason(runErr))
		}
		awaitPoolIdle(t, pool)
		assertNoLeader(t, db)
		pool.Close()
		awaitWorkerSessionsClosed(t, db)
	})

	t.Run("retained_kind_deadline", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		pool := warmedUnlockedWorkerPool(t, c)
		release := lockTableExclusive(t, c, "app.river_job")
		defer release()

		ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- jobs.Run(ctx, pool, newStartupRegistry(nil)) }()

		pgtest.AwaitSQL(t, db, 5*time.Second, 10*time.Millisecond, `SELECT EXISTS (
			SELECT FROM pg_stat_activity
			WHERE datname='orders' AND usename='orders_worker'
			  AND state='active' AND wait_event_type='Lock'
			  AND query LIKE '%app.river_job%'
		) AND NOT EXISTS (SELECT FROM app.river_leader)`)

		var runErr error
		select {
		case runErr = <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("Run did not return after deadline during retained-kind query")
		}
		if !errors.Is(runErr, context.DeadlineExceeded) || errors.Is(runErr, context.Canceled) || jobs.StartupReason(runErr) != "startup_timeout" {
			t.Fatalf("retained-kind deadline Run = %v (reason=%q), want context.DeadlineExceeded/startup_timeout", runErr, jobs.StartupReason(runErr))
		}
		awaitPoolIdle(t, pool)
		assertNoLeader(t, db)
		pool.Close()
		awaitWorkerSessionsClosed(t, db)
	})

	t.Run("retained_kind_live_sql_error", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		pool := warmedRuntimeWorkerPool(t, c.Config("orders_worker"))
		release := lockTableExclusive(t, c, "app.river_job")
		defer release()

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		runErr := jobs.Run(ctx, pool, newStartupRegistry(nil))
		if ctx.Err() != nil {
			t.Fatalf("caller context unexpectedly ended: %v", ctx.Err())
		}
		if runErr == nil || errors.Is(runErr, context.Canceled) || errors.Is(runErr, context.DeadlineExceeded) ||
			errors.Is(runErr, jobs.ErrRegistry) || errors.Is(runErr, jobs.ErrUnknownKind) ||
			jobs.StartupReason(runErr) != "job_startup_failed" {
			t.Fatalf("live SQL lock_timeout Run = %v (reason=%q), want job_startup_failed", runErr, jobs.StartupReason(runErr))
		}
		awaitPoolIdle(t, pool)
		assertNoLeader(t, db)
		pool.Close()
		awaitWorkerSessionsClosed(t, db)
	})

	t.Run("client_start_ping_canceled_and_deadline", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		for _, tc := range []struct {
			name     string
			wantErr  error
			wantText string
			cancel   bool
		}{
			{"canceled", context.Canceled, "startup_canceled", true},
			{"deadline", context.DeadlineExceeded, "startup_timeout", false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tracer := &pingHoldTracer{reached: make(chan struct{})}
				cfg, err := pgxpool.ParseConfig(c.DSN("orders_worker"))
				check(t, err)
				cfg.MaxConns = 4
				cfg.ConnConfig.RuntimeParams["search_path"] = "app, pg_temp"
				cfg.ConnConfig.Tracer = tracer
				warmCtx, warmCancel := context.WithTimeout(t.Context(), 5*time.Second)
				pool, err := pgxpool.NewWithConfig(warmCtx, cfg)
				check(t, err)
				t.Cleanup(pool.Close)
				check(t, pool.Ping(warmCtx))
				warmCancel()
				tracer.armed.Store(true)

				var ctx context.Context
				var cancel context.CancelFunc
				if tc.cancel {
					ctx, cancel = context.WithCancel(t.Context())
				} else {
					ctx, cancel = context.WithTimeout(t.Context(), 1500*time.Millisecond)
				}
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- jobs.Run(ctx, pool, newStartupRegistry(nil)) }()
				select {
				case <-tracer.reached:
				case <-time.After(3 * time.Second):
					t.Fatal("Run never reached River client.Start Ping stage")
				}
				if tc.cancel {
					cancel()
				}
				var runErr error
				select {
				case runErr = <-done:
				case <-time.After(3 * time.Second):
					t.Fatal("Run did not return after interruption at client.Start Ping")
				}
				if !errors.Is(runErr, tc.wantErr) || jobs.StartupReason(runErr) != tc.wantText {
					t.Fatalf("client.Start Ping %s Run = %v (reason=%q), want %v/%q",
						tc.name, runErr, jobs.StartupReason(runErr), tc.wantErr, tc.wantText)
				}
				assertNoLeader(t, db)
				awaitPoolIdle(t, pool)
				pool.Close()
				awaitWorkerSessionsClosed(t, db)
			})
		}
	})

	t.Run("client_start_canceled", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		pool := warmedUnlockedWorkerPool(t, c)
		release := lockTableExclusive(t, c, "app.river_queue")
		defer release()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- jobs.Run(ctx, pool, newStartupRegistry(nil)) }()

		pgtest.AwaitSQL(t, db, 5*time.Second, 10*time.Millisecond, `SELECT EXISTS (
			SELECT FROM pg_stat_activity
			WHERE datname='orders' AND usename='orders_worker'
			  AND state='active' AND wait_event_type='Lock'
			  AND query LIKE '%river_queue%'
		) AND EXISTS (
			SELECT FROM app.river_leader WHERE expires_at > now()
		) AND (
			SELECT count(*) >= 2 FROM pg_stat_activity WHERE datname='orders' AND usename='orders_worker'
		)`)

		cancelAt := time.Now()
		cancel()
		var runErr error
		select {
		case runErr = <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not return after cancellation during client.Start")
		}
		if elapsed := time.Since(cancelAt); elapsed >= 3*time.Second {
			t.Fatalf("client.Start cancel took %v", elapsed)
		}
		if !errors.Is(runErr, context.Canceled) || errors.Is(runErr, context.DeadlineExceeded) || jobs.StartupReason(runErr) != "startup_canceled" {
			t.Fatalf("client.Start cancel Run = %v (reason=%q), want context.Canceled/startup_canceled", runErr, jobs.StartupReason(runErr))
		}
		assertNoLeader(t, db)
		awaitPoolIdle(t, pool)
		pool.Close()
		awaitWorkerSessionsClosed(t, db)
	})

	t.Run("client_start_deadline", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		pool := warmedUnlockedWorkerPool(t, c)
		release := lockTableExclusive(t, c, "app.river_queue")
		defer release()

		ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- jobs.Run(ctx, pool, newStartupRegistry(nil)) }()

		pgtest.AwaitSQL(t, db, 5*time.Second, 10*time.Millisecond, `SELECT EXISTS (
			SELECT FROM pg_stat_activity
			WHERE datname='orders' AND usename='orders_worker'
			  AND state='active' AND wait_event_type='Lock'
			  AND query LIKE '%river_queue%'
		) AND EXISTS (
			SELECT FROM app.river_leader WHERE expires_at > now()
		)`)

		var runErr error
		select {
		case runErr = <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not return after deadline during client.Start")
		}
		if !errors.Is(runErr, context.DeadlineExceeded) || errors.Is(runErr, context.Canceled) || jobs.StartupReason(runErr) != "startup_timeout" {
			t.Fatalf("client.Start deadline Run = %v (reason=%q), want context.DeadlineExceeded/startup_timeout", runErr, jobs.StartupReason(runErr))
		}
		assertNoLeader(t, db)
		awaitPoolIdle(t, pool)
		pool.Close()
		awaitWorkerSessionsClosed(t, db)
	})

	t.Run("client_start_live_sql_error", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		pool := warmedRuntimeWorkerPool(t, c.Config("orders_worker"))
		release := lockTableExclusive(t, c, "app.river_queue")
		defer release()

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		runErr := jobs.Run(ctx, pool, newStartupRegistry(nil))
		if ctx.Err() != nil {
			t.Fatalf("caller context unexpectedly ended: %v", ctx.Err())
		}
		if runErr == nil || errors.Is(runErr, context.Canceled) || errors.Is(runErr, context.DeadlineExceeded) ||
			errors.Is(runErr, jobs.ErrRegistry) || errors.Is(runErr, jobs.ErrUnknownKind) ||
			jobs.StartupReason(runErr) != "job_startup_failed" {
			t.Fatalf("client.Start live SQL error Run = %v (reason=%q), want job_startup_failed", runErr, jobs.StartupReason(runErr))
		}
		assertNoLeader(t, db)
		awaitPoolIdle(t, pool)
		pool.Close()
		awaitWorkerSessionsClosed(t, db)
	})

	t.Run("invalid_registry_and_unknown_retained_kind", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		pool := warmedRuntimeWorkerPool(t, c.Config("orders_worker"))

		bad := jobs.NewRegistry()
		jobs.Register(bad, testQueue, 1, &failingValidateWorker{})
		err = jobs.Run(t.Context(), pool, bad)
		if !errors.Is(err, jobs.ErrRegistry) || jobs.StartupReason(err) != "job_registry_invalid" {
			t.Fatalf("invalid registry Run = %v (reason=%q), want ErrRegistry", err, jobs.StartupReason(err))
		}

		var unknownID int64
		check(t, db.QueryRow(t.Context(), `INSERT INTO app.river_job
			(kind, queue, args, state, max_attempts)
			VALUES ('unregistered_retained_v1', $1, '{}'::jsonb, 'available', 3)
			RETURNING id`, testQueue).Scan(&unknownID))
		err = jobs.Run(t.Context(), pool, newStartupRegistry(nil))
		if !errors.Is(err, jobs.ErrUnknownKind) || !strings.HasPrefix(jobs.StartupReason(err), "job_kind_unregistered") {
			t.Fatalf("unknown retained kind Run = %v (reason=%q), want ErrUnknownKind", err, jobs.StartupReason(err))
		}
		var untouched bool
		check(t, db.QueryRow(t.Context(), `SELECT state='available' AND attempt=0 AND coalesce(cardinality(errors),0)=0
			FROM app.river_job WHERE id=$1`, unknownID).Scan(&untouched))
		if !untouched {
			t.Fatal("unknown retained kind row was altered during failed startup")
		}
		assertNoLeader(t, db)
		pool.Close()
		awaitWorkerSessionsClosed(t, db)
	})

	t.Run("subprocess_sigterm_during_startup_and_healthy_recovery", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		appStartup, appCancel := context.WithTimeout(t.Context(), 5*time.Second)
		appPool, err := postgres.NewPool(appStartup, "orders", c.Config("orders_app"))
		appCancel()
		check(t, err)
		defer appPool.Close()
		inserter, err := enqueue.NewInserter()
		check(t, err)
		var jobID int64
		check(t, pgx.BeginFunc(t.Context(), appPool, func(tx pgx.Tx) error {
			res, err := inserter.InsertTx(t.Context(), tx, startupJobArgs{Token: "after-startup-cancel"}, &river.InsertOpts{Queue: testQueue})
			if err != nil {
				return err
			}
			jobID = res.Job.ID
			return nil
		}))

		writeYAML := func(pg postgres.Config) string {
			t.Helper()
			raw, err := yaml.Marshal(struct {
				Postgres postgres.Config `yaml:"Postgres"`
			}{Postgres: pg})
			check(t, err)
			path := filepath.Join(t.TempDir(), "worker.yaml")
			check(t, os.WriteFile(path, raw, 0o600))
			return path
		}

		blockPG := c.Config("orders_worker")
		blockPG.MaxConns = 4
		blockCfg := writeYAML(blockPG)
		healthyCfg := writeYAML(c.Config("orders_worker"))
		procCtx, procCancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer procCancel()
		cmd := exec.CommandContext(procCtx, os.Args[0], "-test.run=^TestJobsMainStartupSubprocess$")
		cmd.Env = append(os.Environ(), "JOBS_STARTUP_SUBPROCESS=block", "JOBS_STARTUP_CONFIG="+blockCfg)
		stdin, err := cmd.StdinPipe()
		check(t, err)
		stdout, err := cmd.StdoutPipe()
		check(t, err)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		check(t, cmd.Start())

		lineCh := make(chan string, 1)
		go func() {
			line, _ := bufio.NewReader(stdout).ReadString('\n')
			lineCh <- strings.TrimSpace(line)
		}()
		select {
		case line := <-lineCh:
			if line != "WARMED" {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
				t.Fatalf("unexpected subprocess handshake %q (stderr=%q)", line, stderr.String())
			}
		case <-time.After(10 * time.Second):
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("subprocess did not warm pool (stderr=%q)", stderr.String())
		}

		release := lockTableExclusive(t, c, "app.river_queue")
		_, err = io.WriteString(stdin, "go\n")
		check(t, err)
		check(t, stdin.Close())
		pgtest.AwaitSQL(t, db, 5*time.Second, 10*time.Millisecond, `SELECT EXISTS (
			SELECT FROM pg_stat_activity
			WHERE datname='orders' AND usename='orders_worker'
			  AND state='active' AND wait_event_type='Lock'
			  AND query LIKE '%river_queue%'
		) AND EXISTS (
			SELECT FROM app.river_leader WHERE expires_at > now()
		)`)

		check(t, cmd.Process.Signal(syscall.SIGTERM))
		waitErr := cmd.Wait()
		if waitErr == nil || cmd.ProcessState.ExitCode() != 1 {
			t.Fatalf("interrupted startup subprocess exited with err=%v code=%d stderr=%q, want exit 1",
				waitErr, cmd.ProcessState.ExitCode(), stderr.String())
		}
		errOut := stderr.String()
		if !strings.Contains(errOut, "orders jobs failed startup_canceled") ||
			strings.Contains(errOut, "job_startup_failed") ||
			strings.Contains(errOut, probe.Marker) {
			t.Fatalf("unexpected interrupted startup stderr: %q", errOut)
		}
		awaitWorkerSessionsClosed(t, db)
		assertNoLeader(t, db)
		release()
		var jobUntouched bool
		check(t, db.QueryRow(t.Context(), `SELECT state='available' AND attempt=0 AND coalesce(cardinality(errors),0)=0
			FROM app.river_job WHERE id=$1`, jobID).Scan(&jobUntouched))
		if !jobUntouched {
			t.Fatal("pending job was altered by interrupted startup")
		}

		healthy := exec.CommandContext(procCtx, os.Args[0], "-test.run=^TestJobsMainStartupSubprocess$")
		healthy.Env = append(os.Environ(), "JOBS_STARTUP_SUBPROCESS=run", "JOBS_STARTUP_CONFIG="+healthyCfg)
		var healthyStderr bytes.Buffer
		healthy.Stderr = &healthyStderr
		check(t, healthy.Start())
		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond,
			`SELECT state='completed' AND attempt=1 FROM app.river_job WHERE id=$1`, jobID)
		check(t, healthy.Process.Signal(syscall.SIGTERM))
		if err := healthy.Wait(); err != nil {
			t.Fatalf("healthy subprocess shutdown failed: %v stderr=%q", err, healthyStderr.String())
		}
		awaitWorkerSessionsClosed(t, db)
		assertNoLeader(t, db)
	})
}
