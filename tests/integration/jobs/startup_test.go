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
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"go.yaml.in/yaml/v3"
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
	release := sync.OnceFunc(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(ctx)
		_ = conn.Close(ctx)
	})
	t.Cleanup(release)
	return release
}

func newStartupRegistry() *jobs.Registry {
	r := jobs.NewRegistry()
	jobs.Register(r, testQueue, 1, river.WorkFunc(func(context.Context, *river.Job[startupJobArgs]) error {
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

func TestRiverStartupInterruptionAndCleanup(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, ordersRoot, "orders", "app,worker")
	db := adminConn(t, c)

	t.Run("retained_kind_canceled", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		pool := warmedUnlockedWorkerPool(t, c)
		release := lockTableExclusive(t, c, "app.river_job")
		defer release()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- jobs.Run(ctx, pool, newStartupRegistry()) }()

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

	t.Run("retained_kind_live_sql_error", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		pool := warmedRuntimeWorkerPool(t, c.Config("orders_worker"))
		release := lockTableExclusive(t, c, "app.river_job")
		defer release()

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		runErr := jobs.Run(ctx, pool, newStartupRegistry())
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

	t.Run("client_start_canceled", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		pool := warmedUnlockedWorkerPool(t, c)
		release := lockTableExclusive(t, c, "app.river_queue")
		defer release()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- jobs.Run(ctx, pool, newStartupRegistry()) }()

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

	t.Run("client_start_live_sql_error", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		pool := warmedRuntimeWorkerPool(t, c.Config("orders_worker"))
		release := lockTableExclusive(t, c, "app.river_queue")
		defer release()

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		runErr := jobs.Run(ctx, pool, newStartupRegistry())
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

	t.Run("check_worker_access", func(t *testing.T) {
		workerPool := warmedRuntimeWorkerPool(t, c.Config("orders_worker"))
		appCtx, appCancel := context.WithTimeout(t.Context(), 5*time.Second)
		appPool, err := postgres.NewPool(appCtx, "orders", c.Config("orders_app"))
		appCancel()
		check(t, err)
		defer appPool.Close()

		check(t, jobs.CheckWorkerAccess(t.Context(), workerPool))
		if err := jobs.CheckWorkerAccess(t.Context(), appPool); !errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("CheckWorkerAccess(orders_app) = %v, want jobs.ErrAccess", err)
		}

		for _, tc := range []struct {
			name     string
			revoke   string
			restore  string
			wantCode string
		}{
			{
				name:    "river_job_select",
				revoke:  "REVOKE SELECT ON app.river_job FROM orders_worker",
				restore: "GRANT SELECT ON app.river_job TO orders_worker",
			},
			{
				name:    "river_job_update_state",
				revoke:  "REVOKE UPDATE (state) ON app.river_job FROM orders_worker",
				restore: "GRANT UPDATE (state) ON app.river_job TO orders_worker",
			},
			{
				name:    "river_queue_insert",
				revoke:  "REVOKE INSERT ON app.river_queue FROM orders_worker",
				restore: "GRANT INSERT ON app.river_queue TO orders_worker",
			},
			{
				name:    "river_queue_update_updated_at",
				revoke:  "REVOKE UPDATE (updated_at) ON app.river_queue FROM orders_worker",
				restore: "GRANT UPDATE (updated_at) ON app.river_queue TO orders_worker",
			},
			{
				name:    "river_leader_insert_leader_id",
				revoke:  "REVOKE INSERT (leader_id) ON app.river_leader FROM orders_worker",
				restore: "GRANT INSERT (leader_id) ON app.river_leader TO orders_worker",
			},
			{
				name:    "river_leader_delete",
				revoke:  "REVOKE DELETE ON app.river_leader FROM orders_worker",
				restore: "GRANT DELETE ON app.river_leader TO orders_worker",
			},
			{
				name:    "river_bitmask_execute",
				revoke:  "REVOKE EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) FROM orders_worker",
				restore: "GRANT EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state) TO orders_worker",
			},
			{
				name:     "schema_app_usage",
				revoke:   "REVOKE USAGE ON SCHEMA app FROM orders_worker",
				restore:  "GRANT USAGE ON SCHEMA app TO orders_worker",
				wantCode: pgerrcode.InsufficientPrivilege,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := db.Exec(t.Context(), tc.revoke)
				check(t, err)
				defer func() {
					_, restoreErr := db.Exec(context.Background(), tc.restore)
					if restoreErr != nil {
						t.Errorf("restore %s: %v", tc.name, restoreErr)
					}
				}()
				checkErr := jobs.CheckWorkerAccess(t.Context(), workerPool)
				if tc.wantCode != "" {
					if pgErr, ok := errors.AsType[*pgconn.PgError](checkErr); !ok || pgErr.Code != tc.wantCode {
						t.Fatalf("CheckWorkerAccess(%s) = %v, want SQLSTATE %s", tc.name, checkErr, tc.wantCode)
					}
					return
				}
				if !errors.Is(checkErr, jobs.ErrAccess) {
					t.Fatalf("CheckWorkerAccess(%s) = %v, want jobs.ErrAccess", tc.name, checkErr)
				}
			})
		}

		check(t, jobs.CheckWorkerAccess(t.Context(), workerPool))
		workerPool.Close()
		awaitWorkerSessionsClosed(t, db)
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
	Postgres  postgres.Config   `yaml:"Postgres"`
	Telemetry *telemetry.Config `yaml:"Telemetry"`
	Extra     string            `yaml:"Extra"`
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
	srv := httptest.NewTestServer(t, handler)
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	srv.StartTLS()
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
		jobs.Command[workerTelemetryConfig]{
			Owner:        "orders",
			ConfigFile:   cfgPath,
			ShutdownWait: 4 * time.Second,
			Postgres:     func(c *workerTelemetryConfig) postgres.Config { return c.Postgres },
			Telemetry:    func(c *workerTelemetryConfig) *telemetry.Config { return c.Telemetry },
			Run: func(ctx context.Context, pool *pgxpool.Pool, _ workerTelemetryConfig) error {
				return runRegistry(ctx, pool)
			},
		}.Main()
	case "main_with_block_startup":
		jobs.Command[workerTelemetryConfig]{
			Owner:        "orders",
			ConfigFile:   cfgPath,
			ShutdownWait: 4 * time.Second,
			Postgres:     func(c *workerTelemetryConfig) postgres.Config { return c.Postgres },
			Telemetry:    func(c *workerTelemetryConfig) *telemetry.Config { return c.Telemetry },
			Run: func(ctx context.Context, pool *pgxpool.Pool, _ workerTelemetryConfig) error {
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
		}.Main()
	case "main_with_drain_timeout":
		jobs.Command[workerTelemetryConfig]{
			Owner:        "orders",
			ConfigFile:   cfgPath,
			ShutdownWait: 4 * time.Second,
			Postgres:     func(c *workerTelemetryConfig) postgres.Config { return c.Postgres },
			Telemetry:    func(c *workerTelemetryConfig) *telemetry.Config { return c.Telemetry },
			Run: func(ctx context.Context, pool *pgxpool.Pool, _ workerTelemetryConfig) error {
				r := jobs.NewRegistry()
				r.SetStopBudget(150*time.Millisecond, 400*time.Millisecond)
				jobs.Register(r, testQueue, 1, river.WorkFunc(func(jobCtx context.Context, _ *river.Job[telemetryJobArgs]) error {
					conn, err := pool.Acquire(jobCtx)
					if err != nil {
						return err
					}
					defer conn.Release()
					_, _ = fmt.Fprintln(os.Stdout, "HELD_CONN")
					<-jobCtx.Done()
					_, _ = fmt.Fprintln(os.Stdout, "JOB_CTX_DONE")
					select {}
				}))
				return jobs.Run(ctx, pool, r)
			},
		}.Main()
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
		cmd := exec.CommandContext(procCtx, os.Args[0], "-test.run=^TestJobsWorkerTelemetrySubprocess$")
		cmd.Env = append(cleanPGEnv(os.Environ()), "JOBS_TELEMETRY_SUBPROCESS=main_with", "JOBS_TELEMETRY_CONFIG="+cfgPath)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
		cmd.WaitDelay = 10 * time.Second
		check(t, cmd.Start())
		waitCmd := sync.OnceValue(func() error {
			procCancel()
			return cmd.Wait()
		})
		t.Cleanup(func() { _ = waitCmd() })

		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond,
			`SELECT (SELECT state='completed' AND attempt=1 FROM app.river_job WHERE id=$1)
			    AND (SELECT state='discarded' AND attempt=1 FROM app.river_job WHERE id=$2)`,
			okJobID, failJobID)
		awaitCollectorMetric(t, captured, "db_pool_connections")

		if err := waitCmd(); err != nil && (!errors.Is(err, context.Canceled) || cmd.ProcessState == nil || !cmd.ProcessState.Success()) {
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
		cmd := exec.CommandContext(procCtx, bin, "-f", cfgPath)
		cmd.Env = cleanPGEnv(os.Environ())
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
		cmd.WaitDelay = 10 * time.Second
		check(t, cmd.Start())
		waitCmd := sync.OnceValue(func() error {
			procCancel()
			return cmd.Wait()
		})
		t.Cleanup(func() { _ = waitCmd() })

		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond,
			`SELECT (SELECT status='expired' AND revision=2 FROM app.order_draft WHERE tenant_id=$1 AND draft_id=$2)
			    AND (SELECT state='completed' AND attempt=1 FROM app.river_job WHERE id=$3)`,
			tenantID, draftID, jobID)
		awaitCollectorMetric(t, captured, "db_pool_connections")

		if err := waitCmd(); err != nil && (!errors.Is(err, context.Canceled) || cmd.ProcessState == nil || !cmd.ProcessState.Success()) {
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

	t.Run("startup_canceled_with_blackhole_collector_and_healthy_recovery", func(t *testing.T) {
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
		healthyCfg := writeWorkerTelemetryYAML(t, c.Config("orders_worker"), nil, "recovery")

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
		if stderr.String() != "orders jobs failed startup_canceled\n" ||
			strings.Contains(stderr.String(), endpoint) ||
			strings.Contains(stderr.String(), probe.Marker) {
			t.Fatalf("unexpected canceled startup stderr: %q", stderr.String())
		}
		awaitWorkerSessionsClosed(t, db)
		assertNoLeader(t, db)
		release()
		var untouched bool
		check(t, db.QueryRow(t.Context(), `SELECT state='available' AND attempt=0 AND coalesce(cardinality(errors),0)=0
			FROM app.river_job WHERE id=$1`, jobID).Scan(&untouched))
		if !untouched {
			t.Fatal("pending job was altered by canceled startup")
		}

		healthyCtx, stopHealthy := context.WithCancel(procCtx)
		healthy := exec.CommandContext(healthyCtx, os.Args[0], "-test.run=^TestJobsWorkerTelemetrySubprocess$")
		healthy.Env = append(cleanPGEnv(os.Environ()), "JOBS_TELEMETRY_SUBPROCESS=main_with", "JOBS_TELEMETRY_CONFIG="+healthyCfg)
		var healthyStderr bytes.Buffer
		healthy.Stderr = &healthyStderr
		healthy.Cancel = func() error { return healthy.Process.Signal(syscall.SIGTERM) }
		healthy.WaitDelay = 10 * time.Second
		check(t, healthy.Start())
		waitHealthy := sync.OnceValue(func() error {
			stopHealthy()
			return healthy.Wait()
		})
		t.Cleanup(func() { _ = waitHealthy() })
		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond,
			`SELECT state='completed' AND attempt=1 FROM app.river_job WHERE id=$1`, jobID)
		if err := waitHealthy(); err != nil && (!errors.Is(err, context.Canceled) || healthy.ProcessState == nil || !healthy.ProcessState.Success()) {
			t.Fatalf("healthy subprocess shutdown failed: %v stderr=%q", err, healthyStderr.String())
		}
		awaitWorkerSessionsClosed(t, db)
		assertNoLeader(t, db)
	})

	t.Run("drain_timeout_with_stop_budget_and_held_pool_conn", func(t *testing.T) {
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
		jobID := insertJob(t, telemetryJobArgs{Case: "block_drain"}, testQueue, 1, "", "")
		endpoint, caFile, _ := startBlackholeOTLPCollector(t)
		cfgPath := writeWorkerTelemetryYAML(t, c.Config("orders_worker"), &telemetry.Config{
			Enabled:          true,
			Endpoint:         endpoint,
			CAFile:           caFile,
			SampleRatio:      1,
			ExportIntervalMs: 60000,
		}, "drain-timeout")

		procCtx, procCancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer procCancel()
		cmd := exec.CommandContext(procCtx, os.Args[0], "-test.run=^TestJobsWorkerTelemetrySubprocess$")
		cmd.Env = append(cleanPGEnv(os.Environ()), "JOBS_TELEMETRY_SUBPROCESS=main_with_drain_timeout", "JOBS_TELEMETRY_CONFIG="+cfgPath)
		stdout, err := cmd.StdoutPipe()
		check(t, err)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		check(t, cmd.Start())

		heldCh := make(chan struct{})
		jobCanceledCh := make(chan struct{})
		scanDone := make(chan struct{})
		go func() {
			defer close(scanDone)
			scanner := bufio.NewScanner(stdout)
			closeHeld := sync.OnceFunc(func() { close(heldCh) })
			closeCanceled := sync.OnceFunc(func() { close(jobCanceledCh) })
			for scanner.Scan() {
				switch strings.TrimSpace(scanner.Text()) {
				case "HELD_CONN":
					closeHeld()
				case "JOB_CTX_DONE":
					closeCanceled()
				}
			}
		}()

		select {
		case <-heldCh:
		case <-scanDone:
			_ = cmd.Wait()
			t.Fatalf("worker exited before holding pool conn (stderr=%q)", stderr.String())
		case <-time.After(10 * time.Second):
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("timed out waiting for worker to hold pool conn (stderr=%q)", stderr.String())
		}
		pgtest.AwaitSQL(t, db, 5*time.Second, 20*time.Millisecond,
			`SELECT state='running' AND attempt=1 FROM app.river_job WHERE id=$1`, jobID)

		stopAt := time.Now()
		check(t, cmd.Process.Signal(syscall.SIGTERM))
		waitErr := cmd.Wait()
		elapsed := time.Since(stopAt)
		<-scanDone

		if waitErr == nil || cmd.ProcessState.ExitCode() != 1 {
			t.Fatalf("drain timeout exited err=%v code=%d stderr=%q, want exit 1", waitErr, cmd.ProcessState.ExitCode(), stderr.String())
		}
		if stderr.String() != "orders jobs failed job_drain_timeout\n" {
			t.Fatalf("drain timeout stderr = %q, want %q", stderr.String(), "orders jobs failed job_drain_timeout\n")
		}
		select {
		case <-jobCanceledCh:
		default:
			t.Fatal("attempt context was not canceled by custom softStop before drain timeout")
		}
		if elapsed >= 2*time.Second {
			t.Fatalf("drain timeout did not respect custom SetStopBudget or blocked on cleanup: %v", elapsed)
		}
		awaitWorkerSessionsClosed(t, db)
	})
}
