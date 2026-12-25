//go:build integration

package jobs_test

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/hex"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"go.yaml.in/yaml/v2"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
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
	if _, err := backoff.Retry(t.Context(), func() (struct{}, error) {
		if pool.Stat().AcquiredConns() == 0 {
			return struct{}{}, nil
		}
		return struct{}{}, fmt.Errorf("pool retained %d acquired conns", pool.Stat().AcquiredConns())
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(2*time.Second)); err != nil {
		t.Fatal(err)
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

type telemetryJobArgs struct {
	Case    string `json:"case"`
	Email   string `json:"email,omitempty"`
	Token   string `json:"token,omitempty"`
	Payload string `json:"payload,omitempty"`
}

func (telemetryJobArgs) Kind() string { return "jobs_telemetry_test_v1" }

type orderDraftExpiryArgs struct {
	TenantID string `json:"tenant_id"`
	DraftID  string `json:"draft_id"`
	Revision int64  `json:"revision"`
}

func (orderDraftExpiryArgs) Kind() string { return "order_draft_expiry_v1" }

type workerTelemetryConfig struct {
	Postgres  postgres.Config
	Telemetry *telemetry.Config
	Extra     string
}

type workerNoTelemetryConfig struct {
	Postgres postgres.Config
	Extra    string
}

type otlpCollector struct {
	mu      sync.Mutex
	traces  [][]byte
	metrics [][]byte
}

func (c *otlpCollector) add(path string, body []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	copied := bytes.Clone(body)
	switch path {
	case "/v1/traces":
		c.traces = append(c.traces, copied)
	case "/v1/metrics":
		c.metrics = append(c.metrics, copied)
	}
}

func (c *otlpCollector) snapshot() (traces, metrics [][]byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	traces = slices.Clone(c.traces)
	metrics = slices.Clone(c.metrics)
	return traces, metrics
}

func (c *otlpCollector) hasMetric(name string) bool {
	_, metricPayloads := c.snapshot()
	for _, raw := range metricPayloads {
		var req colmetricspb.ExportMetricsServiceRequest
		if proto.Unmarshal(raw, &req) != nil {
			continue
		}
		for _, rm := range req.GetResourceMetrics() {
			for _, sm := range rm.GetScopeMetrics() {
				for _, m := range sm.GetMetrics() {
					if m.GetName() == name {
						return true
					}
				}
			}
		}
	}
	return false
}

func startOTLPServer(t *testing.T, handler http.HandlerFunc) (endpoint, caFile string) {
	t.Helper()
	srv := httptest.NewUnstartedServer(handler)
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	caFile = filepath.Join(t.TempDir(), "collector-ca.pem")
	check(t, os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600))
	return strings.TrimPrefix(srv.URL, "https://"), caFile
}

func startLocalOTLPCollector(t *testing.T) (endpoint, caFile string, captured *otlpCollector) {
	t.Helper()
	captured = &otlpCollector{}
	endpoint, caFile = startOTLPServer(t, func(w http.ResponseWriter, r *http.Request) {
		var reader io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			gz, err := gzip.NewReader(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			defer gz.Close()
			reader = gz
		}
		body, _ := io.ReadAll(reader)
		captured.add(r.URL.Path, body)
		w.WriteHeader(http.StatusOK)
	})
	return endpoint, caFile, captured
}

func startBlackholeOTLPCollector(t *testing.T) (endpoint, caFile string, blocked <-chan struct{}) {
	t.Helper()
	started := make(chan struct{})
	endpoint, caFile = startOTLPServer(t, func(_ http.ResponseWriter, r *http.Request) {
		n, err := io.Copy(io.Discard, r.Body)
		if err == nil && n > 0 && r.URL.Path == "/v1/metrics" {
			select {
			case started <- struct{}{}:
			case <-r.Context().Done():
				return
			}
		}
		<-r.Context().Done()
	})
	return endpoint, caFile, started
}

func cleanPGEnv(env []string) []string {
	return slices.DeleteFunc(slices.Clone(env), func(entry string) bool {
		return strings.HasPrefix(entry, "PG")
	})
}

func writeWorkerTelemetryYAML(t *testing.T, pg postgres.Config, tel *telemetry.Config, extra string) string {
	t.Helper()
	var raw []byte
	var err error
	if tel != nil {
		raw, err = yaml.Marshal(struct {
			Postgres  postgres.Config   `yaml:"Postgres"`
			Telemetry *telemetry.Config `yaml:"Telemetry"`
			Extra     string            `yaml:"Extra,omitempty"`
		}{Postgres: pg, Telemetry: tel, Extra: extra})
	} else {
		raw, err = yaml.Marshal(struct {
			Postgres postgres.Config `yaml:"Postgres"`
			Extra    string          `yaml:"Extra,omitempty"`
		}{Postgres: pg, Extra: extra})
	}
	check(t, err)
	path := filepath.Join(t.TempDir(), "worker.yaml")
	check(t, os.WriteFile(path, raw, 0o600))
	return path
}

func kvMap(attrs []*commonpb.KeyValue) map[string]string {
	out := make(map[string]string, len(attrs))
	for _, kv := range attrs {
		switch v := kv.GetValue().GetValue().(type) {
		case *commonpb.AnyValue_StringValue:
			out[kv.GetKey()] = v.StringValue
		case *commonpb.AnyValue_IntValue:
			out[kv.GetKey()] = strconv.FormatInt(v.IntValue, 10)
		case *commonpb.AnyValue_BoolValue:
			out[kv.GetKey()] = strconv.FormatBool(v.BoolValue)
		case *commonpb.AnyValue_DoubleValue:
			out[kv.GetKey()] = strconv.FormatFloat(v.DoubleValue, 'f', -1, 64)
		}
	}
	return out
}

func TestJobsWorkerTelemetrySubprocess(t *testing.T) {
	mode := os.Getenv("JOBS_TELEMETRY_SUBPROCESS")
	if mode == "" {
		return
	}
	cfgPath := os.Getenv("JOBS_TELEMETRY_CONFIG")
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })
	os.Args = []string{"jobs-telemetry-subprocess", "-f", cfgPath}

	runRegistry := func(ctx context.Context, pool *pgxpool.Pool) error {
		r := jobs.NewRegistry()
		jobs.Register(r, testQueue, 1, river.WorkFunc(func(_ context.Context, job *river.Job[telemetryJobArgs]) error {
			switch job.Args.Case {
			case "fail_private":
				return fmt.Errorf("provider failure %s %s %s", job.Args.Email, job.Args.Token, probe.Marker)
			case "hold":
				_, _ = fmt.Fprintln(os.Stdout, "IN_FLIGHT")
				<-ctx.Done()
				return nil
			default:
				return nil
			}
		}))
		return jobs.Run(ctx, pool, r)
	}

	switch mode {
	case "main_with":
		jobs.MainWith("orders", cfgPath, 4*time.Second,
			func(c *workerTelemetryConfig) postgres.Config { return c.Postgres },
			func(c *workerTelemetryConfig) *telemetry.Config { return c.Telemetry },
			func(ctx context.Context, pool *pgxpool.Pool, _ workerTelemetryConfig) error {
				return runRegistry(ctx, pool)
			},
		)
	case "main_with_no_telemetry":
		jobs.MainWith("orders", cfgPath, 4*time.Second,
			func(c *workerNoTelemetryConfig) postgres.Config { return c.Postgres },
			jobs.NoTelemetry,
			func(ctx context.Context, pool *pgxpool.Pool, _ workerNoTelemetryConfig) error {
				return runRegistry(ctx, pool)
			},
		)
	case "main_with_block_startup":
		jobs.MainWith("orders", cfgPath, 4*time.Second,
			func(c *workerTelemetryConfig) postgres.Config { return c.Postgres },
			func(c *workerTelemetryConfig) *telemetry.Config { return c.Telemetry },
			func(ctx context.Context, pool *pgxpool.Pool, _ workerTelemetryConfig) error {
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
				_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
				return runRegistry(ctx, pool)
			},
		)
	case "main_with_partial_init_access":
		jobs.MainWith("orders", cfgPath, 4*time.Second,
			func(c *workerTelemetryConfig) postgres.Config { return c.Postgres },
			func(c *workerTelemetryConfig) *telemetry.Config { return c.Telemetry },
			func(ctx context.Context, pool *pgxpool.Pool, _ workerTelemetryConfig) error {
				pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				if err := pool.Ping(pingCtx); err != nil {
					return err
				}
				return jobs.ErrAccess
			},
		)
	}
}

func TestRiverWorkerTelemetryLifecycle(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, ordersRoot, "orders", "app,worker")
	db := adminConn(t, c)

	appStartup, appCancel := context.WithTimeout(t.Context(), 5*time.Second)
	appPool, err := postgres.NewPool(appStartup, "orders", c.Config("orders_app"))
	appCancel()
	check(t, err)
	t.Cleanup(appPool.Close)
	inserter, err := enqueue.NewInserter()
	check(t, err)

	insertJob := func(t *testing.T, args river.JobArgs, queue string, maxAttempts int, traceparent, opRef string) int64 {
		t.Helper()
		metaMap := map[string]string{}
		if traceparent != "" {
			metaMap["traceparent"] = traceparent
		}
		if opRef != "" {
			metaMap["op_ref"] = opRef
		}
		var meta []byte
		if len(metaMap) > 0 {
			var err error
			meta, err = json.Marshal(metaMap)
			check(t, err)
		}
		var jobID int64
		check(t, pgx.BeginFunc(t.Context(), appPool, func(tx pgx.Tx) error {
			res, err := inserter.InsertTx(t.Context(), tx, args, &river.InsertOpts{
				Queue:       queue,
				MaxAttempts: maxAttempts,
				Metadata:    meta,
			})
			if err != nil {
				return err
			}
			jobID = res.Job.ID
			return nil
		}))
		return jobID
	}

	awaitCollectorMetric := func(t *testing.T, captured *otlpCollector, name string) {
		t.Helper()
		if _, err := backoff.Retry(t.Context(), func() (struct{}, error) {
			if captured.hasMetric(name) {
				return struct{}{}, nil
			}
			return struct{}{}, fmt.Errorf("collector did not receive metric %q before timeout", name)
		}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(5*time.Second)); err != nil {
			t.Fatal(err)
		}
	}

	checkAttemptLog := func(t *testing.T, stdout string, jobID int64, outcome, reason string) {
		t.Helper()
		count := 0
		for _, entry := range loggedAttempts(t, stdout) {
			if entry.JobID != jobID {
				continue
			}
			count++
			if entry.Attempt != 1 || entry.Outcome != outcome || entry.Reason != reason {
				t.Fatalf("attempt log disagrees with River job %d", jobID)
			}
		}
		if count != 1 {
			t.Fatalf("got %d attempt logs for River job %d, want 1", count, jobID)
		}
	}

	t.Run("enabled_export_main_with_signals_pool_and_markers", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)

		const (
			parentTrace   = "0123456789abcdef0123456789abcdef"
			parentSpan    = "0123456789abcdef"
			opRef         = "fedcba9876543210"
			emailMarker   = "secret-worker-recipient@example.test"
			tokenMarker   = "eyJprivate-worker-token-marker"
			payloadMarker = "private-worker-payload-marker"
		)
		traceparent := "00-" + parentTrace + "-" + parentSpan + "-01"
		okJobID := insertJob(t, telemetryJobArgs{
			Case:    "ok",
			Email:   emailMarker,
			Token:   tokenMarker,
			Payload: payloadMarker,
		}, testQueue, 1, traceparent, opRef)
		failJobID := insertJob(t, telemetryJobArgs{
			Case:    "fail_private",
			Email:   emailMarker,
			Token:   tokenMarker,
			Payload: payloadMarker,
		}, testQueue, 1, "", opRef)

		endpoint, caFile, captured := startLocalOTLPCollector(t)
		cfgPath := writeWorkerTelemetryYAML(t, c.Config("orders_worker"), &telemetry.Config{
			Enabled:          true,
			Endpoint:         endpoint,
			CAFile:           caFile,
			SampleRatio:      1,
			ExportIntervalMs: 100,
		}, "enabled-worker")

		procCtx, procCancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer procCancel()
		cmd := exec.CommandContext(procCtx, os.Args[0], "-test.run=^TestJobsWorkerTelemetrySubprocess$")
		cmd.Env = append(cleanPGEnv(os.Environ()), "JOBS_TELEMETRY_SUBPROCESS=main_with", "JOBS_TELEMETRY_CONFIG="+cfgPath)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		check(t, cmd.Start())

		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond,
			`SELECT (SELECT state='completed' AND attempt=1 FROM app.river_job WHERE id=$1)
			    AND (SELECT state='discarded' AND attempt=1 FROM app.river_job WHERE id=$2)`,
			okJobID, failJobID)
		awaitCollectorMetric(t, captured, "db_pool_connections")

		check(t, cmd.Process.Signal(syscall.SIGTERM))
		if err := cmd.Wait(); err != nil {
			t.Fatalf("enabled worker shutdown failed: %v stdout=%q stderr=%q", err, stdout.String(), stderr.String())
		}
		awaitWorkerSessionsClosed(t, db)
		assertNoLeader(t, db)

		tracePayloads, metricPayloads := captured.snapshot()
		if len(tracePayloads) == 0 || len(metricPayloads) == 0 {
			t.Fatalf("expected exported traces (%d) and metrics (%d)", len(tracePayloads), len(metricPayloads))
		}

		var combined strings.Builder
		combined.WriteString(stdout.String())
		combined.WriteString(stderr.String())
		failed := inspectJob(t, db, failJobID)
		if failed.errorCount != 1 || failed.firstError != "job_failed" {
			t.Fatalf("expected one job_failed error for River job %d", failJobID)
		}
		combined.WriteString(failed.rawErrors)

		checkAttemptLog(t, stdout.String(), failJobID, "failed", failed.firstError)

		type observedSpan struct {
			service string
			traceID string
			attrs   map[string]string
			status  string
		}
		var attemptSpans []observedSpan
		for _, raw := range tracePayloads {
			var req coltracepb.ExportTraceServiceRequest
			check(t, proto.Unmarshal(raw, &req))
			combined.WriteString(req.String())
			for _, rs := range req.GetResourceSpans() {
				svc := kvMap(rs.GetResource().GetAttributes())["service.name"]
				for _, ss := range rs.GetScopeSpans() {
					for _, sp := range ss.GetSpans() {
						if sp.GetName() == "river.attempt" {
							attemptSpans = append(attemptSpans, observedSpan{
								service: svc,
								traceID: hex.EncodeToString(sp.GetTraceId()),
								attrs:   kvMap(sp.GetAttributes()),
								status:  sp.GetStatus().GetMessage(),
							})
						}
					}
				}
			}
		}
		if len(attemptSpans) != 2 {
			t.Fatalf("expected exactly 2 river.attempt spans without duplicates, got %d (%+v)", len(attemptSpans), attemptSpans)
		}
		byID := make(map[string]observedSpan, 2)
		for _, sp := range attemptSpans {
			if sp.service != "orders-jobs" {
				t.Fatalf("span service.name = %q, want orders-jobs", sp.service)
			}
			id := sp.attrs["job.id"]
			if _, dup := byID[id]; dup {
				t.Fatalf("duplicate river.attempt span for job.id=%s", id)
			}
			byID[id] = sp
		}
		okSpan, ok := byID[strconv.FormatInt(okJobID, 10)]
		if !ok || okSpan.traceID != parentTrace ||
			okSpan.attrs["job.queue"] != testQueue ||
			okSpan.attrs["job.kind"] != "jobs_telemetry_test_v1" ||
			okSpan.attrs["job.attempt"] != "1" ||
			okSpan.attrs["job.max_attempts"] != "1" ||
			okSpan.attrs["job.outcome"] != "success" ||
			okSpan.attrs["job.reason"] != "" ||
			okSpan.attrs["job.exhausted"] != "false" ||
			okSpan.attrs["operation.ref"] != opRef {
			t.Fatalf("unexpected success attempt span: %+v", okSpan)
		}
		failSpan, ok := byID[strconv.FormatInt(failJobID, 10)]
		if !ok ||
			failSpan.attrs["job.attempt"] != "1" ||
			failSpan.attrs["job.outcome"] != "failed" ||
			failSpan.attrs["job.reason"] != failed.firstError ||
			failSpan.attrs["job.exhausted"] != "true" ||
			failSpan.attrs["operation.ref"] != opRef ||
			failSpan.status != "job_failed" {
			t.Fatalf("unexpected failed attempt span: %+v", failSpan)
		}

		attemptCounts := make(map[string]int64)
		var durationCount uint64
		poolStates := make(map[string]bool)
		sawCanceledMetric := false
		sawEmptyWaitMetric := false
		for _, raw := range metricPayloads {
			var req colmetricspb.ExportMetricsServiceRequest
			check(t, proto.Unmarshal(raw, &req))
			combined.WriteString(req.String())
			for _, rm := range req.GetResourceMetrics() {
				svc := kvMap(rm.GetResource().GetAttributes())["service.name"]
				if svc != "orders-jobs" {
					t.Fatalf("metric service.name = %q, want orders-jobs", svc)
				}
				for _, sm := range rm.GetScopeMetrics() {
					for _, m := range sm.GetMetrics() {
						switch m.GetName() {
						case "jobs_attempts_total":
							for _, dp := range m.GetSum().GetDataPoints() {
								attrs := kvMap(dp.GetAttributes())
								key := attrs["job.queue"] + "|" + attrs["job.kind"] + "|" + attrs["job.outcome"] + "|" + attrs["job.exhausted"]
								if m.GetSum().GetAggregationTemporality() == metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE {
									attemptCounts[key] = max(attemptCounts[key], dp.GetAsInt())
								} else {
									attemptCounts[key] += dp.GetAsInt()
								}
							}
						case "jobs_attempt_duration_seconds":
							var batch uint64
							for _, dp := range m.GetHistogram().GetDataPoints() {
								batch += dp.GetCount()
							}
							if m.GetHistogram().GetAggregationTemporality() == metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE {
								durationCount = max(durationCount, batch)
							} else {
								durationCount += batch
							}
						case "db_pool_connections":
							for _, dp := range m.GetGauge().GetDataPoints() {
								attrs := kvMap(dp.GetAttributes())
								if attrs["db.pool.role"] == "worker" {
									poolStates[attrs["state"]] = true
								}
							}
						case "db_pool_acquire_canceled_total":
							for _, dp := range m.GetSum().GetDataPoints() {
								if kvMap(dp.GetAttributes())["db.pool.role"] == "worker" {
									sawCanceledMetric = true
								}
							}
						case "db_pool_empty_wait_seconds_total":
							for _, dp := range m.GetSum().GetDataPoints() {
								if kvMap(dp.GetAttributes())["db.pool.role"] == "worker" {
									sawEmptyWaitMetric = true
								}
							}
						}
					}
				}
			}
		}
		if len(attemptCounts) != 2 ||
			attemptCounts[testQueue+"|jobs_telemetry_test_v1|success|false"] != 1 ||
			attemptCounts[testQueue+"|jobs_telemetry_test_v1|failed|true"] != 1 {
			t.Fatalf("unexpected jobs_attempts_total counts: %v", attemptCounts)
		}
		if durationCount != 2 {
			t.Fatalf("jobs_attempt_duration_seconds count = %d, want 2", durationCount)
		}
		for _, st := range []string{"acquired", "idle", "constructing", "max"} {
			if !poolStates[st] {
				t.Fatalf("missing worker db_pool_connections state %q (got %v)", st, poolStates)
			}
		}
		if !sawCanceledMetric || !sawEmptyWaitMetric {
			t.Fatalf("missing worker pool counters: canceled=%v empty_wait=%v", sawCanceledMetric, sawEmptyWaitMetric)
		}
		workerPass, err := os.ReadFile(c.Config("orders_worker").PasswordFile)
		check(t, err)
		allText := combined.String()
		for _, secret := range []string{emailMarker, tokenMarker, payloadMarker, probe.Marker, strings.TrimSpace(string(workerPass))} {
			if strings.Contains(allText, secret) {
				t.Fatalf("exported worker telemetry, logs, stderr, or river errors leaked %q", secret)
			}
		}
	})

	t.Run("enabled_export_real_orders_jobs_command", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.draft_request, app.order_draft, app.river_job, app.river_leader, app.river_queue")
		check(t, err)

		bin := filepath.Join(t.TempDir(), "orders-jobs")
		build := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "../../../examples/messaging/orders/cmd/orders-jobs")
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("build orders-jobs failed: %v\n%s", err, out)
		}

		const (
			tenantID    = "10000000-0000-4000-8000-000000000001"
			draftID     = "20000000-0000-4000-8000-000000000001"
			principalID = "30000000-0000-4000-8000-000000000001"
			productID   = "40000000-0000-4000-8000-000000000001"
			parentTrace = "abcdef0123456789abcdef0123456789"
			parentSpan  = "abcdef0123456789"
			opRef       = "0123456789abcdef"
		)
		_, err = db.Exec(t.Context(), `INSERT INTO app.order_draft
			(tenant_id, draft_id, principal_id, product_id, quantity, amount_minor, currency, offer_revision, revision, status, expires_at)
			VALUES ($1, $2, $3, $4, 1, 1000, 'USD', 1, 1, 'draft', now() - interval '1 second')`,
			tenantID, draftID, principalID, productID)
		check(t, err)
		jobID := insertJob(t, orderDraftExpiryArgs{TenantID: tenantID, DraftID: draftID, Revision: 1},
			"default", 3, "00-"+parentTrace+"-"+parentSpan+"-01", opRef)

		endpoint, caFile, captured := startLocalOTLPCollector(t)
		cfgPath := writeWorkerTelemetryYAML(t, c.Config("orders_worker"), &telemetry.Config{
			Enabled:          true,
			Endpoint:         endpoint,
			CAFile:           caFile,
			SampleRatio:      1,
			ExportIntervalMs: 100,
		}, "")

		procCtx, procCancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer procCancel()
		cmd := exec.CommandContext(procCtx, bin, "-f", cfgPath)
		cmd.Env = cleanPGEnv(os.Environ())
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		check(t, cmd.Start())

		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond,
			`SELECT (SELECT status='expired' AND revision=2 FROM app.order_draft WHERE tenant_id=$1 AND draft_id=$2)
			    AND (SELECT state='completed' AND attempt=1 FROM app.river_job WHERE id=$3)`,
			tenantID, draftID, jobID)
		awaitCollectorMetric(t, captured, "db_pool_connections")

		check(t, cmd.Process.Signal(syscall.SIGTERM))
		if err := cmd.Wait(); err != nil {
			t.Fatalf("orders-jobs shutdown failed: %v stdout=%q stderr=%q", err, stdout.String(), stderr.String())
		}
		awaitWorkerSessionsClosed(t, db)
		assertNoLeader(t, db)

		tracePayloads, metricPayloads := captured.snapshot()
		var riverSpans int
		var sawExpirySpan bool
		for _, raw := range tracePayloads {
			var req coltracepb.ExportTraceServiceRequest
			check(t, proto.Unmarshal(raw, &req))
			for _, rs := range req.GetResourceSpans() {
				if kvMap(rs.GetResource().GetAttributes())["service.name"] != "orders-jobs" {
					t.Fatalf("orders-jobs trace service.name = %q", kvMap(rs.GetResource().GetAttributes())["service.name"])
				}
				for _, ss := range rs.GetScopeSpans() {
					for _, sp := range ss.GetSpans() {
						if sp.GetName() == "river.attempt" {
							riverSpans++
							attrs := kvMap(sp.GetAttributes())
							if attrs["job.id"] == strconv.FormatInt(jobID, 10) &&
								attrs["job.kind"] == "order_draft_expiry_v1" &&
								attrs["job.outcome"] == "success" &&
								attrs["operation.ref"] == opRef {
								sawExpirySpan = true
							}
						}
					}
				}
			}
		}
		if riverSpans != 1 || !sawExpirySpan {
			t.Fatalf("orders-jobs exported riverSpans=%d sawExpirySpan=%v", riverSpans, sawExpirySpan)
		}
		var sawPool, sawAttempts bool
		for _, raw := range metricPayloads {
			var req colmetricspb.ExportMetricsServiceRequest
			check(t, proto.Unmarshal(raw, &req))
			for _, rm := range req.GetResourceMetrics() {
				if kvMap(rm.GetResource().GetAttributes())["service.name"] != "orders-jobs" {
					t.Fatalf("orders-jobs metric service.name = %q", kvMap(rm.GetResource().GetAttributes())["service.name"])
				}
				for _, sm := range rm.GetScopeMetrics() {
					for _, m := range sm.GetMetrics() {
						if m.GetName() == "db_pool_connections" {
							sawPool = true
						}
						if m.GetName() == "jobs_attempts_total" {
							sawAttempts = true
						}
					}
				}
			}
		}
		if !sawPool || !sawAttempts {
			t.Fatalf("orders-jobs missing metrics: pool=%v attempts=%v", sawPool, sawAttempts)
		}
	})

	t.Run("disabled_and_no_telemetry_without_collector", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			mode string
			tel  *telemetry.Config
		}{
			{"omitted", "main_with", nil},
			{"disabled_flag", "main_with", &telemetry.Config{Enabled: false}},
			{"no_telemetry_opt_out", "main_with_no_telemetry", nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
				check(t, err)
				jobID := insertJob(t, telemetryJobArgs{Case: "ok"}, testQueue, 1, "", "")
				cfgPath := writeWorkerTelemetryYAML(t, c.Config("orders_worker"), tc.tel, tc.name)

				procCtx, procCancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer procCancel()
				cmd := exec.CommandContext(procCtx, os.Args[0], "-test.run=^TestJobsWorkerTelemetrySubprocess$")
				cmd.Env = append(cleanPGEnv(os.Environ()), "JOBS_TELEMETRY_SUBPROCESS="+tc.mode, "JOBS_TELEMETRY_CONFIG="+cfgPath)
				var stderr bytes.Buffer
				cmd.Stderr = &stderr
				check(t, cmd.Start())

				pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond,
					`SELECT state='completed' AND attempt=1 FROM app.river_job WHERE id=$1`, jobID)
				check(t, cmd.Process.Signal(syscall.SIGTERM))
				if err := cmd.Wait(); err != nil {
					t.Fatalf("%s shutdown failed: %v stderr=%q", tc.name, err, stderr.String())
				}
				awaitWorkerSessionsClosed(t, db)
				assertNoLeader(t, db)
			})
		}

		t.Run("no_telemetry_rejects_stray_yaml_telemetry_before_work", func(t *testing.T) {
			_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
			check(t, err)
			jobID := insertJob(t, telemetryJobArgs{Case: "ok"}, testQueue, 1, "", "")
			const secretEndpoint = "secret-stray-collector.test:4318"
			cfgPath := writeWorkerTelemetryYAML(t, c.Config("orders_worker"), &telemetry.Config{
				Enabled:     true,
				Endpoint:    secretEndpoint,
				CAFile:      "/secret/ca.pem",
				SampleRatio: 1,
			}, "stray")

			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestJobsWorkerTelemetrySubprocess$")
			cmd.Env = append(cleanPGEnv(os.Environ()), "JOBS_TELEMETRY_SUBPROCESS=main_with_no_telemetry", "JOBS_TELEMETRY_CONFIG="+cfgPath)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			runErr := cmd.Run()
			if runErr == nil || cmd.ProcessState.ExitCode() != 1 {
				t.Fatalf("stray Telemetry on NoTelemetry worker exited err=%v code=%d stderr=%q", runErr, cmd.ProcessState.ExitCode(), stderr.String())
			}
			if stderr.String() != "orders jobs failed worker_config_invalid\n" || strings.Contains(stderr.String(), secretEndpoint) {
				t.Fatalf("unexpected stderr for stray Telemetry: %q", stderr.String())
			}
			var untouched bool
			check(t, db.QueryRow(t.Context(), `SELECT state='available' AND attempt=0 FROM app.river_job WHERE id=$1`, jobID).Scan(&untouched))
			if !untouched {
				t.Fatal("queued job was altered despite stray Telemetry config rejection")
			}
			awaitWorkerSessionsClosed(t, db)
			assertNoLeader(t, db)
		})
	})

	t.Run("invalid_enabled_telemetry_rejected_before_work", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		jobID := insertJob(t, telemetryJobArgs{Case: "ok"}, testQueue, 1, "", "")
		const secretMarker = "SECRET_INVALID_TELEMETRY_CANARY"
		cfgPath := writeWorkerTelemetryYAML(t, c.Config("orders_worker"), &telemetry.Config{
			Enabled:     true,
			Endpoint:    "https://" + secretMarker + ".test:4318",
			CAFile:      "/" + secretMarker + "/ca.pem",
			SampleRatio: 1,
		}, secretMarker)

		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestJobsWorkerTelemetrySubprocess$")
		cmd.Env = append(cleanPGEnv(os.Environ()), "JOBS_TELEMETRY_SUBPROCESS=main_with", "JOBS_TELEMETRY_CONFIG="+cfgPath)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		runErr := cmd.Run()
		if runErr == nil || cmd.ProcessState.ExitCode() != 1 {
			t.Fatalf("invalid enabled telemetry exited err=%v code=%d stderr=%q", runErr, cmd.ProcessState.ExitCode(), stderr.String())
		}
		if stderr.String() != "orders jobs failed worker_config_invalid\n" || strings.Contains(stderr.String(), secretMarker) {
			t.Fatalf("unexpected stderr on invalid telemetry: %q", stderr.String())
		}
		var untouched bool
		check(t, db.QueryRow(t.Context(), `SELECT state='available' AND attempt=0 FROM app.river_job WHERE id=$1`, jobID).Scan(&untouched))
		if !untouched {
			t.Fatal("queued job was altered despite invalid telemetry config")
		}
		awaitWorkerSessionsClosed(t, db)
		assertNoLeader(t, db)
	})

	t.Run("collector_outage_never_alters_job_or_blocks_shutdown", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		endpoint, caFile, blocked := startBlackholeOTLPCollector(t)
		cfgPath := writeWorkerTelemetryYAML(t, c.Config("orders_worker"), &telemetry.Config{
			Enabled:          true,
			Endpoint:         endpoint,
			CAFile:           caFile,
			SampleRatio:      1,
			ExportIntervalMs: 100,
		}, "outage")

		procCtx, procCancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer procCancel()
		cmd := exec.CommandContext(procCtx, os.Args[0], "-test.run=^TestJobsWorkerTelemetrySubprocess$")
		cmd.Env = append(cleanPGEnv(os.Environ()), "JOBS_TELEMETRY_SUBPROCESS=main_with", "JOBS_TELEMETRY_CONFIG="+cfgPath)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		check(t, cmd.Start())
		defer func() {
			if cmd.ProcessState == nil {
				procCancel()
				_ = cmd.Wait()
			}
		}()

		select {
		case <-blocked:
		case <-time.After(5 * time.Second):
			t.Fatal("worker did not send metrics to the blocked collector before enqueue")
		}
		jobID := insertJob(t, telemetryJobArgs{Case: "ok"}, testQueue, 1, "", "")
		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond,
			`SELECT state='completed' AND attempt=1 FROM app.river_job WHERE id=$1`, jobID)

		stopAt := time.Now()
		check(t, cmd.Process.Signal(syscall.SIGTERM))
		if err := cmd.Wait(); err != nil {
			t.Fatalf("worker failed to shut down cleanly during collector outage: %v stdout=%q stderr=%q", err, stdout.String(), stderr.String())
		}
		if elapsed := time.Since(stopAt); elapsed > 3*time.Second {
			t.Fatalf("worker shutdown was not bounded during collector outage: %v", elapsed)
		}
		checkAttemptLog(t, stdout.String(), jobID, "success", "")
		allOut := stdout.String() + stderr.String()
		if strings.Contains(allOut, endpoint) || strings.Contains(allOut, "127.0.0.1") {
			t.Fatalf("collector outage leaked endpoint address in worker output: %q", allOut)
		}
		awaitWorkerSessionsClosed(t, db)
		assertNoLeader(t, db)
	})

	t.Run("normal_shutdown_with_accepted_inflight_job_flushes_telemetry", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		const opRef = "1122334455667788"
		jobID := insertJob(t, telemetryJobArgs{Case: "hold"}, testQueue, 1, "", opRef)
		endpoint, caFile, captured := startLocalOTLPCollector(t)
		cfgPath := writeWorkerTelemetryYAML(t, c.Config("orders_worker"), &telemetry.Config{
			Enabled:          true,
			Endpoint:         endpoint,
			CAFile:           caFile,
			SampleRatio:      1,
			ExportIntervalMs: 100,
		}, "inflight")

		procCtx, procCancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer procCancel()
		cmd := exec.CommandContext(procCtx, os.Args[0], "-test.run=^TestJobsWorkerTelemetrySubprocess$")
		cmd.Env = append(cleanPGEnv(os.Environ()), "JOBS_TELEMETRY_SUBPROCESS=main_with", "JOBS_TELEMETRY_CONFIG="+cfgPath)
		stdout, err := cmd.StdoutPipe()
		check(t, err)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		check(t, cmd.Start())

		readyCh := make(chan error, 1)
		go func() {
			scanner := bufio.NewScanner(stdout)
			for scanner.Scan() {
				if strings.TrimSpace(scanner.Text()) == "IN_FLIGHT" {
					readyCh <- nil
					return
				}
			}
			if err := scanner.Err(); err != nil {
				readyCh <- err
				return
			}
			readyCh <- io.ErrUnexpectedEOF
		}()
		select {
		case err := <-readyCh:
			if err != nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
				t.Fatalf("waiting for inflight job: %v (stderr=%q)", err, stderr.String())
			}
		case <-time.After(15 * time.Second):
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("timed out waiting for inflight job (stderr=%q)", stderr.String())
		}
		pgtest.AwaitSQL(t, db, 5*time.Second, 20*time.Millisecond,
			`SELECT state='running' AND attempt=1 FROM app.river_job WHERE id=$1`, jobID)
		awaitCollectorMetric(t, captured, "db_pool_connections")

		check(t, cmd.Process.Signal(syscall.SIGTERM))
		if err := cmd.Wait(); err != nil {
			t.Fatalf("inflight job shutdown failed: %v stderr=%q", err, stderr.String())
		}
		var completed bool
		check(t, db.QueryRow(t.Context(), `SELECT state='completed' AND attempt=1 FROM app.river_job WHERE id=$1`, jobID).Scan(&completed))
		if !completed {
			t.Fatal("accepted inflight job did not complete during graceful shutdown")
		}
		awaitWorkerSessionsClosed(t, db)
		assertNoLeader(t, db)

		tracePayloads, metricPayloads := captured.snapshot()
		var matchingSpans int
		for _, raw := range tracePayloads {
			var req coltracepb.ExportTraceServiceRequest
			check(t, proto.Unmarshal(raw, &req))
			for _, rs := range req.GetResourceSpans() {
				for _, ss := range rs.GetScopeSpans() {
					for _, sp := range ss.GetSpans() {
						if sp.GetName() == "river.attempt" {
							attrs := kvMap(sp.GetAttributes())
							if attrs["job.id"] == strconv.FormatInt(jobID, 10) && attrs["job.outcome"] == "success" && attrs["operation.ref"] == opRef {
								matchingSpans++
							}
						}
					}
				}
			}
		}
		if matchingSpans != 1 {
			t.Fatalf("expected 1 flushed river.attempt span after graceful shutdown, got %d", matchingSpans)
		}
		var sawAttempts bool
		for _, raw := range metricPayloads {
			var req colmetricspb.ExportMetricsServiceRequest
			check(t, proto.Unmarshal(raw, &req))
			for _, rm := range req.GetResourceMetrics() {
				for _, sm := range rm.GetScopeMetrics() {
					for _, m := range sm.GetMetrics() {
						if m.GetName() == "jobs_attempts_total" {
							sawAttempts = true
						}
					}
				}
			}
		}
		if !sawAttempts {
			t.Fatal("expected flushed jobs_attempts_total after graceful shutdown")
		}
	})

	t.Run("startup_cancel_and_partial_init_error_preserve_reason_with_blackhole_collector", func(t *testing.T) {
		t.Run("startup_canceled", func(t *testing.T) {
			_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
			check(t, err)
			jobID := insertJob(t, telemetryJobArgs{Case: "ok"}, testQueue, 1, "", "")
			endpoint, caFile, _ := startBlackholeOTLPCollector(t)
			blockPG := c.Config("orders_worker")
			blockPG.MaxConns = 4
			cfgPath := writeWorkerTelemetryYAML(t, blockPG, &telemetry.Config{
				Enabled:          true,
				Endpoint:         endpoint,
				CAFile:           caFile,
				SampleRatio:      1,
				ExportIntervalMs: 100,
			}, "cancel")

			procCtx, procCancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer procCancel()
			cmd := exec.CommandContext(procCtx, os.Args[0], "-test.run=^TestJobsWorkerTelemetrySubprocess$")
			cmd.Env = append(cleanPGEnv(os.Environ()), "JOBS_TELEMETRY_SUBPROCESS=main_with_block_startup", "JOBS_TELEMETRY_CONFIG="+cfgPath)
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
					t.Fatalf("unexpected startup handshake %q (stderr=%q)", line, stderr.String())
				}
			case <-time.After(10 * time.Second):
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
				t.Fatalf("worker did not warm pool (stderr=%q)", stderr.String())
			}

			release := lockTableExclusive(t, c, "app.river_queue")
			defer release()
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

			stopAt := time.Now()
			check(t, cmd.Process.Signal(syscall.SIGTERM))
			waitErr := cmd.Wait()
			elapsed := time.Since(stopAt)
			if waitErr == nil || cmd.ProcessState.ExitCode() != 1 {
				t.Fatalf("canceled startup exited err=%v code=%d stderr=%q, want exit 1", waitErr, cmd.ProcessState.ExitCode(), stderr.String())
			}
			if elapsed > 4*time.Second {
				t.Fatalf("canceled startup shutdown was not bounded during collector outage: %v", elapsed)
			}
			if stderr.String() != "orders jobs failed startup_canceled\n" || strings.Contains(stderr.String(), endpoint) {
				t.Fatalf("unexpected canceled startup stderr: %q", stderr.String())
			}
			awaitWorkerSessionsClosed(t, db)
			assertNoLeader(t, db)
			release()
			var untouched bool
			check(t, db.QueryRow(t.Context(), `SELECT state='available' AND attempt=0 FROM app.river_job WHERE id=$1`, jobID).Scan(&untouched))
			if !untouched {
				t.Fatal("pending job was altered by canceled startup")
			}
		})

		t.Run("partial_init_access_error", func(t *testing.T) {
			_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
			check(t, err)
			jobID := insertJob(t, telemetryJobArgs{Case: "ok"}, testQueue, 1, "", "")
			endpoint, caFile, _ := startBlackholeOTLPCollector(t)
			cfgPath := writeWorkerTelemetryYAML(t, c.Config("orders_worker"), &telemetry.Config{
				Enabled:          true,
				Endpoint:         endpoint,
				CAFile:           caFile,
				SampleRatio:      1,
				ExportIntervalMs: 100,
			}, "partial-init")

			start := time.Now()
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestJobsWorkerTelemetrySubprocess$")
			cmd.Env = append(cleanPGEnv(os.Environ()), "JOBS_TELEMETRY_SUBPROCESS=main_with_partial_init_access", "JOBS_TELEMETRY_CONFIG="+cfgPath)
			var stdout, stderr bytes.Buffer
			cmd.Stdout = &stdout
			cmd.Stderr = &stderr
			runErr := cmd.Run()
			elapsed := time.Since(start)
			if runErr == nil || cmd.ProcessState.ExitCode() != 1 {
				t.Fatalf("partial init failure exited err=%v code=%d stderr=%q, want exit 1", runErr, cmd.ProcessState.ExitCode(), stderr.String())
			}
			if elapsed > 3*time.Second {
				t.Fatalf("partial init cleanup was not bounded during collector outage: %v", elapsed)
			}
			if stderr.String() != "orders jobs failed job_access_check_failed\n" || strings.Contains(stdout.String()+stderr.String(), endpoint) {
				t.Fatalf("unexpected partial init output stdout=%q stderr=%q", stdout.String(), stderr.String())
			}
			awaitWorkerSessionsClosed(t, db)
			assertNoLeader(t, db)
			var untouched bool
			check(t, db.QueryRow(t.Context(), `SELECT state='available' AND attempt=0 FROM app.river_job WHERE id=$1`, jobID).Scan(&untouched))
			if !untouched {
				t.Fatal("pending job was altered by partial init failure")
			}
		})
	})
}
