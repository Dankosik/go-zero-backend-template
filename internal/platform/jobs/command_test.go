package jobs

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/protobuf/proto"

	jobtelemetry "example.com/backend/internal/platform/jobs/internal/telemetry"
	"example.com/backend/internal/platform/jobs/jobstest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/worker"
)

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buf.Bytes())
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *syncLogBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

func captureLogs(t testing.TB) *syncLogBuffer {
	t.Helper()
	buf := &syncLogBuffer{}
	prev := slog.Default()
	slog.SetDefault(local.NewLogger(buf))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

func discardLogs(t testing.TB) {
	t.Helper()
	prev := slog.Default()
	slog.SetDefault(local.NewLogger(io.Discard))
	t.Cleanup(func() { slog.SetDefault(prev) })
}

func isolateWorkerTelemetry(t *testing.T) {
	t.Helper()
	oteltest.IsolateGlobals(t)
	discardLogs(t)
	otel.SetMeterProvider(noop.NewMeterProvider())
}

type spyMeterProvider struct {
	metric.MeterProvider
	onUnregister func()
}

func (p *spyMeterProvider) Meter(name string, opts ...metric.MeterOption) metric.Meter {
	return &spyMeter{Meter: p.MeterProvider.Meter(name, opts...), onUnregister: p.onUnregister}
}

type spyMeter struct {
	metric.Meter
	onUnregister func()
}

func (m *spyMeter) RegisterCallback(f metric.Callback, instruments ...metric.Observable) (metric.Registration, error) {
	reg, err := m.Meter.RegisterCallback(f, instruments...)
	if err != nil {
		return nil, err
	}
	return &spyRegistration{Registration: reg, onUnregister: m.onUnregister}, nil
}

type spyRegistration struct {
	metric.Registration
	onUnregister func()
}

func (r *spyRegistration) Unregister() error {
	if r.onUnregister != nil {
		r.onUnregister()
	}
	return r.Registration.Unregister()
}

func writeTestPGFixture(t *testing.T) (addr, caPath, passPath string) {
	t.Helper()
	fix := postgrestest.WriteFixture(t, "worker-secret-pass-canary\n")
	return fix.Address, fix.CAFile, fix.PasswordFile
}

func writeWorkerYAML(t *testing.T, owner, addr, caPath, passPath, extra string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "worker.yaml")
	content := fmt.Sprintf(`Postgres:
  Address: %s
  Database: %s
  User: %s_worker
  PasswordFile: %s
  CAFile: %s
  MaxConns: 1
%s`, addr, owner, owner, passPath, caPath, extra)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func collectPoolMetricNames(t *testing.T, reader *sdkmetric.ManualReader) map[string]bool {
	t.Helper()
	names := make(map[string]bool)
	for name := range oteltest.CollectMetrics(t, reader) {
		if strings.HasPrefix(name, "db_pool_") {
			names[name] = true
		}
	}
	return names
}

func startWorkerCollector(t *testing.T, handler http.HandlerFunc) (endpoint, caFile string) {
	t.Helper()
	srv := httptest.NewTestServer(t, handler)
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	srv.StartTLS()
	caFile = filepath.Join(t.TempDir(), "collector-ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return strings.TrimPrefix(srv.URL, "https://"), caFile
}

func startBlackholeCollector(t *testing.T) (endpoint, caFile string) {
	t.Helper()
	done := t.Context().Done()
	return startWorkerCollector(t, func(http.ResponseWriter, *http.Request) {
		<-done
	})
}

func TestServeRejectsInvalidConfigAndNilHooks(t *testing.T) {
	type custom struct {
		Postgres postgres.Config `yaml:"Postgres"`
		Extra    string          `yaml:"Extra"`
	}
	pgFn := func(c *custom) postgres.Config { return c.Postgres }
	runFn := func(context.Context, *pgxpool.Pool, custom) error { return nil }

	if err := (Command[custom]{Owner: "test", Telemetry: NoTelemetry[custom], Run: runFn}).serve(t.Context(), "missing.yaml"); !errors.Is(err, ErrRegistry) {
		t.Fatalf("nil pg returned %v, want ErrRegistry", err)
	}
	if err := (Command[custom]{Owner: "test", Postgres: pgFn, Run: runFn}).serve(t.Context(), "missing.yaml"); !errors.Is(err, ErrRegistry) {
		t.Fatalf("nil telemetry selector returned %v, want ErrRegistry", err)
	}
	if err := (Command[custom]{Owner: "test", Postgres: pgFn, Telemetry: NoTelemetry[custom]}).serve(t.Context(), "missing.yaml"); !errors.Is(err, ErrRegistry) {
		t.Fatalf("nil run returned %v, want ErrRegistry", err)
	}

	cmd := Command[custom]{Owner: "test", Postgres: pgFn, Telemetry: NoTelemetry[custom], Run: runFn}

	file := filepath.Join(t.TempDir(), "worker.yaml")
	if err := os.WriteFile(file, []byte("Postgres:\n  Address: 127.0.0.1:5432\nUnknown: value\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := cmd.serve(t.Context(), file); !errors.Is(err, ErrConfig) {
		t.Fatalf("unknown YAML field returned %v, want ErrConfig", err)
	}

	strayTelemetry := filepath.Join(t.TempDir(), "stray.yaml")
	if err := os.WriteFile(strayTelemetry, []byte("Postgres:\n  Address: 127.0.0.1:5432\nTelemetry:\n  Enabled: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := cmd.serve(t.Context(), strayTelemetry); !errors.Is(err, ErrConfig) {
		t.Fatalf("telemetry block on telemetry-free config returned %v, want ErrConfig", err)
	}

	validFile := filepath.Join(t.TempDir(), "valid.yaml")
	if err := os.WriteFile(validFile, []byte("Postgres:\n  Address: 127.0.0.1:5432\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	noEnter := Command[custom]{
		Owner:     "test",
		Postgres:  pgFn,
		Telemetry: NoTelemetry[custom],
		Run: func(context.Context, *pgxpool.Pool, custom) error {
			t.Fatal("run entered on canceled/expired context")
			return nil
		},
	}
	if err := noEnter.serve(canceled, validFile); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled serve returned %v, want context.Canceled", err)
	}
	expired, expireCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer expireCancel()
	if err := noEnter.serve(expired, validFile); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pre-expired serve returned %v, want context.DeadlineExceeded", err)
	}
}

func TestServeTelemetrySelectionAndValidation(t *testing.T) {
	isolateWorkerTelemetry(t)
	addr, caPath, passPath := writeTestPGFixture(t)

	t.Run("invalid_enabled_telemetry_rejected_before_run", func(t *testing.T) {
		type workerCfg struct {
			Postgres  postgres.Config   `yaml:"Postgres"`
			Telemetry *telemetry.Config `yaml:"Telemetry"`
		}
		cfgFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, "Telemetry:\n  Enabled: true\n  Endpoint: https://bad.example.test:4318\n  SampleRatio: 1\n")
		entered := false
		err := (Command[workerCfg]{
			Owner:     "orders",
			Postgres:  func(c *workerCfg) postgres.Config { return c.Postgres },
			Telemetry: func(c *workerCfg) *telemetry.Config { return c.Telemetry },
			Run: func(context.Context, *pgxpool.Pool, workerCfg) error {
				entered = true
				return nil
			},
		}).serve(t.Context(), cfgFile)
		if !errors.Is(err, telemetry.ErrConfig) {
			t.Fatalf("invalid enabled telemetry returned %v, want telemetry.ErrConfig", err)
		}
		if entered {
			t.Fatal("run entered despite invalid enabled telemetry config")
		}
	})

	t.Run("absent_or_disabled_telemetry_runs_without_collector", func(t *testing.T) {
		type workerCfg struct {
			Postgres  postgres.Config   `yaml:"Postgres"`
			Telemetry *telemetry.Config `yaml:"Telemetry"`
		}
		for _, tc := range []struct {
			name  string
			extra string
		}{
			{"omitted", ""},
			{"disabled", "Telemetry:\n  Enabled: false\n"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cfgFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, tc.extra)
				entered := false
				err := (Command[workerCfg]{
					Owner:     "orders",
					Postgres:  func(c *workerCfg) postgres.Config { return c.Postgres },
					Telemetry: func(c *workerCfg) *telemetry.Config { return c.Telemetry },
					Run: func(_ context.Context, pool *pgxpool.Pool, _ workerCfg) error {
						entered = true
						if pool == nil {
							t.Fatal("nil pool passed to run")
						}
						return nil
					},
				}).serve(t.Context(), cfgFile)
				if err != nil {
					t.Fatalf("%s returned %v", tc.name, err)
				}
				if !entered {
					t.Fatalf("%s did not enter run", tc.name)
				}
			})
		}
	})

	t.Run("explicit_no_telemetry_runs_without_collector", func(t *testing.T) {
		type workerCfg struct {
			Postgres postgres.Config `yaml:"Postgres"`
		}
		cfgFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, "")
		entered := false
		err := (Command[workerCfg]{
			Owner:     "orders",
			Postgres:  func(c *workerCfg) postgres.Config { return c.Postgres },
			Telemetry: NoTelemetry[workerCfg],
			Run: func(_ context.Context, pool *pgxpool.Pool, _ workerCfg) error {
				entered = true
				if pool == nil {
					t.Fatal("nil pool passed to run")
				}
				return nil
			},
		}).serve(t.Context(), cfgFile)
		if err != nil {
			t.Fatalf("NoTelemetry returned %v", err)
		}
		if !entered {
			t.Fatal("NoTelemetry did not enter run")
		}
	})

	t.Run("mid_startup_cancel_across_telemetry_start_preserves_context_error", func(t *testing.T) {
		endpoint, collectorCA := startBlackholeCollector(t)
		telYAML := fmt.Sprintf("Telemetry:\n  Enabled: true\n  Endpoint: %s\n  CAFile: %s\n  SampleRatio: 1\n  ExportIntervalMs: 60000\n", endpoint, collectorCA)
		cfgFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, telYAML)

		ctx, cancel := context.WithCancel(t.Context())
		err := (Command[Config]{
			Owner:    "orders",
			Postgres: func(c *Config) postgres.Config { return c.Postgres },
			Telemetry: func(c *Config) *telemetry.Config {
				cancel()
				return c.Telemetry
			},
			Run: func(context.Context, *pgxpool.Pool, Config) error {
				t.Fatal("run entered after mid-startup cancellation")
				return nil
			},
		}).serve(ctx, cfgFile)
		if !errors.Is(err, context.Canceled) || errors.Is(err, telemetry.ErrConfig) {
			t.Fatalf("mid-startup cancel across telemetry.Start returned %v, want context.Canceled", err)
		}
		if StartupReason(err) != "startup_canceled" {
			t.Fatalf("StartupReason(%v) = %q, want startup_canceled", err, StartupReason(err))
		}
	})
}

func TestWorkerUnregistersPoolMetricsBeforeClose(t *testing.T) {
	fix := postgrestest.WriteFixture(t, "worker-secret-pass-canary\n")

	cases := []struct {
		name       string
		startupErr error
		runErr     error
	}{
		{name: "normal_return"},
		{name: "run_error", runErr: ErrAccess},
		{name: "startup_error", startupErr: ErrAccess},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolateWorkerTelemetry(t)
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() { _ = mp.Shutdown(context.WithoutCancel(t.Context())) })

			var poolRef *pgxpool.Pool
			otel.SetMeterProvider(&spyMeterProvider{
				MeterProvider: mp,
				onUnregister: func() {
					if poolRef == nil || postgrestest.IsClosedPool(t.Context(), poolRef) {
						t.Error("pool must remain open until observation stops")
					}
				},
			})

			var observedDuringRun map[string]bool
			observe := func(pool *pgxpool.Pool) {
				poolRef = pool
				observedDuringRun = collectPoolMetricNames(t, reader)
			}
			err := worker.Run(t.Context(), worker.Options{
				Owner:       "orders",
				ServiceName: "orders-jobs",
				Postgres:    fix.Config("orders", "orders_worker"),
				CheckAccess: func(_ context.Context, pool *pgxpool.Pool) error {
					if tc.startupErr != nil {
						observe(pool)
					}
					return tc.startupErr
				},
			}, func(_ context.Context, pool *pgxpool.Pool) error {
				if tc.startupErr != nil {
					t.Fatal("run entered despite startup failure")
				}
				observe(pool)
				return tc.runErr
			})
			wantErr := tc.runErr
			if tc.startupErr != nil {
				wantErr = tc.startupErr
			}
			if !errors.Is(err, wantErr) {
				t.Fatalf("Run returned %v, want %v", err, wantErr)
			}
			for _, wantMetric := range []string{"db_pool_connections", "db_pool_acquire_canceled_total", "db_pool_empty_wait_seconds_total"} {
				if !observedDuringRun[wantMetric] {
					t.Fatalf("missing pool metric %s during run (got %v)", wantMetric, observedDuringRun)
				}
			}
			if poolRef == nil || !postgrestest.IsClosedPool(t.Context(), poolRef) {
				t.Fatal("pool was not closed on exit")
			}
			if after := collectPoolMetricNames(t, reader); len(after) != 0 {
				t.Fatalf("pool metrics still emitted after Run: %v", after)
			}
		})
	}
}

func TestWorkerTelemetryFlushOrder(t *testing.T) {
	for _, tc := range []struct {
		name       string
		startupErr error
	}{
		{name: "after_run_cancellation"},
		{name: "after_startup_access_failure", startupErr: ErrAccess},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateWorkerTelemetry(t)
			fix := postgrestest.WriteFixture(t, "worker-secret-pass-canary\n")
			wantPoolClosed := tc.startupErr != nil
			var poolRef atomic.Pointer[pgxpool.Pool]
			var sawTraces, sawMetrics, sawPoolMetric atomic.Bool
			endpoint, collectorCA := startWorkerCollector(t, func(w http.ResponseWriter, r *http.Request) {
				if pool := poolRef.Load(); pool == nil {
					t.Errorf("missing pool during %s export", r.URL.Path)
				} else if closed := postgrestest.IsClosedPool(r.Context(), pool); closed != wantPoolClosed {
					t.Errorf("pool closed during %s export = %t, want %t", r.URL.Path, closed, wantPoolClosed)
				}
				var reader io.Reader = r.Body
				if r.Header.Get("Content-Encoding") == "gzip" {
					gz, err := gzip.NewReader(r.Body)
					if err != nil {
						t.Error(err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					defer gz.Close()
					reader = gz
				}
				body, err := io.ReadAll(reader)
				if err != nil || len(body) == 0 {
					t.Errorf("missing shutdown payload for %s: %v", r.URL.Path, err)
				}
				if bytes.Contains(body, []byte("worker-secret-pass-canary")) {
					t.Errorf("%s payload leaked worker password canary", r.URL.Path)
				}
				switch r.URL.Path {
				case "/v1/traces":
					sawTraces.Store(true)
				case "/v1/metrics":
					var req colmetricspb.ExportMetricsServiceRequest
					if err := proto.Unmarshal(body, &req); err != nil {
						t.Errorf("decode metric export: %v", err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					for _, rm := range req.GetResourceMetrics() {
						for _, sm := range rm.GetScopeMetrics() {
							for _, m := range sm.GetMetrics() {
								if m.GetName() == "db_pool_connections" && len(m.GetGauge().GetDataPoints()) != 0 {
									sawPoolMetric.Store(true)
								}
							}
						}
					}
					sawMetrics.Store(true)
				}
				w.WriteHeader(http.StatusOK)
			})

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			emit := func(ctx context.Context, pool *pgxpool.Pool) {
				poolRef.Store(pool)
				_, span := otel.Tracer(jobtelemetry.ScopeName).Start(ctx, "worker.shutdown.probe")
				span.End()
				jobstest.EmitAttemptMetrics(ctx)
			}
			err := worker.Run(ctx, worker.Options{
				Owner:       "orders",
				ServiceName: "orders-jobs",
				Postgres:    fix.Config("orders", "orders_worker"),
				Telemetry: &telemetry.Config{
					Enabled: true, Endpoint: endpoint, CAFile: collectorCA, SampleRatio: 1, ExportIntervalMs: 60000,
				},
				CheckAccess: func(ctx context.Context, pool *pgxpool.Pool) error {
					if tc.startupErr != nil {
						emit(ctx, pool)
					}
					return tc.startupErr
				},
			}, func(ctx context.Context, pool *pgxpool.Pool) error {
				if tc.startupErr != nil {
					t.Fatal("run entered despite startup failure")
				}
				defer emit(ctx, pool)
				cancel()
				return nil
			})
			if !errors.Is(err, tc.startupErr) {
				t.Fatalf("Run returned %v, want %v", err, tc.startupErr)
			}
			if !sawTraces.Load() || !sawMetrics.Load() {
				t.Fatalf("missing shutdown export: traces=%t metrics=%t", sawTraces.Load(), sawMetrics.Load())
			}
			if want := !wantPoolClosed; sawPoolMetric.Load() != want {
				t.Errorf("shutdown export included pool gauge = %t, want %t", sawPoolMetric.Load(), want)
			}
			if pool := poolRef.Load(); pool == nil || !postgrestest.IsClosedPool(t.Context(), pool) {
				t.Error("pool remained open after Run")
			}
		})
	}
}

func TestServeTelemetryBoundedOutageShutdown(t *testing.T) {
	t.Run("partial_init_postgres_error_bounds_blackhole_shutdown_and_preserves_error", func(t *testing.T) {
		isolateWorkerTelemetry(t)
		logs := captureLogs(t)

		addr, caPath, _ := writeTestPGFixture(t)
		endpoint, collectorCA := startBlackholeCollector(t)
		telYAML := fmt.Sprintf("Telemetry:\n  Enabled: true\n  Endpoint: %s\n  CAFile: %s\n  SampleRatio: 1\n  ExportIntervalMs: 100\n", endpoint, collectorCA)
		missingPass := filepath.Join(t.TempDir(), "missing-password")
		cfgFile := writeWorkerYAML(t, "orders", addr, caPath, missingPass, telYAML)

		start := time.Now()
		err := (Command[Config]{
			Owner:     "orders",
			Postgres:  func(c *Config) postgres.Config { return c.Postgres },
			Telemetry: func(c *Config) *telemetry.Config { return c.Telemetry },
			Run: func(context.Context, *pgxpool.Pool, Config) error {
				t.Fatal("run entered despite invalid postgres config")
				return nil
			},
		}).serve(t.Context(), cfgFile)
		elapsed := time.Since(start)
		if !errors.Is(err, postgres.ErrConfig) {
			t.Fatalf("partial init postgres failure returned %v, want postgres.ErrConfig", err)
		}
		if elapsed > 1500*time.Millisecond {
			t.Fatalf("telemetry shutdown after partial init failure was not bounded: %v", elapsed)
		}
		if strings.Contains(logs.String(), endpoint) || strings.Contains(logs.String(), "127.0.0.1") {
			t.Fatalf("logs leaked collector endpoint during partial init outage: %s", logs.String())
		}
	})

	t.Run("run_error_bounds_blackhole_shutdown_and_preserves_error", func(t *testing.T) {
		isolateWorkerTelemetry(t)
		logs := captureLogs(t)

		addr, caPath, passPath := writeTestPGFixture(t)
		endpoint, collectorCA := startBlackholeCollector(t)
		telYAML := fmt.Sprintf("Telemetry:\n  Enabled: true\n  Endpoint: %s\n  CAFile: %s\n  SampleRatio: 1\n  ExportIntervalMs: 100\n", endpoint, collectorCA)
		cfgFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, telYAML)

		var poolRef *pgxpool.Pool
		start := time.Now()
		err := (Command[Config]{
			Owner:     "orders",
			Postgres:  func(c *Config) postgres.Config { return c.Postgres },
			Telemetry: func(c *Config) *telemetry.Config { return c.Telemetry },
			Run: func(ctx context.Context, pool *pgxpool.Pool, _ Config) error {
				poolRef = pool
				spanCtx, span := otel.Tracer(jobtelemetry.ScopeName).Start(ctx, "worker.outage.probe")
				span.SetStatus(otelcodes.Error, ErrAccess.Error())
				span.End()
				jobstest.EmitAttemptMetrics(spanCtx)
				return ErrAccess
			},
		}).serve(t.Context(), cfgFile)
		elapsed := time.Since(start)
		if !errors.Is(err, ErrAccess) {
			t.Fatalf("partial init run failure returned %v, want ErrAccess", err)
		}
		if poolRef == nil || !postgrestest.IsClosedPool(t.Context(), poolRef) {
			t.Fatal("pool was not closed after partial init run failure")
		}
		if elapsed > 1500*time.Millisecond {
			t.Fatalf("telemetry shutdown after run failure was not bounded: %v", elapsed)
		}
		if strings.Contains(logs.String(), endpoint) || strings.Contains(logs.String(), "127.0.0.1") {
			t.Fatalf("logs leaked collector endpoint during run failure outage: %s", logs.String())
		}
	})
}

func TestExecuteRedactsStderrAndRejectsInvalidFlagsOrNilHooks(t *testing.T) {
	isolateWorkerTelemetry(t)
	addr, caPath, passPath := writeTestPGFixture(t)
	const secretMarker = "SECRET_CONFIG_CANARY_8842"

	invalidTelFile := writeWorkerYAML(t, "orders", addr, caPath, passPath,
		"Telemetry:\n  Enabled: true\n  Endpoint: https://"+secretMarker+".test:4318\n  CAFile: /"+secretMarker+"/ca.pem\n  SampleRatio: 1\n")
	invalidPGFile := writeWorkerYAML(t, "orders", addr, caPath, filepath.Join(t.TempDir(), secretMarker+"-missing-pass"), "")
	validFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, "")

	pgFn := func(c *Config) postgres.Config { return c.Postgres }
	telFn := func(c *Config) *telemetry.Config { return c.Telemetry }
	okRun := func(context.Context, *pgxpool.Pool, Config) error { return nil }

	for _, tc := range []struct {
		name       string
		configFile string
		args       []string
		run        func(context.Context, *pgxpool.Pool, Config) error
		wantStderr string
	}{
		{"invalid_enabled_telemetry", validFile, []string{"-f", invalidTelFile}, okRun, "orders jobs failed worker_config_invalid\n"},
		{"invalid_postgres_config", validFile, []string{"-f", invalidPGFile}, okRun, "orders jobs failed worker_config_invalid\n"},
		{"extra_positional_arg", validFile, []string{"-f", validFile, secretMarker}, okRun, "orders jobs failed worker_config_invalid\n"},
		{"unknown_flag_name_redacted", validFile, []string{"--" + secretMarker + "=leak"}, okRun, "orders jobs failed worker_config_invalid\n"},
		{"duplicate_f_flag_rejected", validFile, []string{"-f", validFile, "-f", secretMarker}, okRun, "orders jobs failed worker_config_invalid\n"},
		{"blank_f_flag_rejected", validFile, []string{"-f", "   "}, okRun, "orders jobs failed worker_config_invalid\n"},
		{"nil_run", validFile, []string{"-f", validFile}, nil, "orders jobs failed job_registry_invalid\n"},
		{"nil_run_without_default_file", "", nil, nil, "orders jobs failed job_registry_invalid\n"},
		{"access_failure_preserves_reason", validFile, []string{"-f", validFile}, func(context.Context, *pgxpool.Pool, Config) error { return ErrAccess }, "orders jobs failed job_access_check_failed\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stderr bytes.Buffer
			cmd := Command[Config]{
				Owner:      "orders",
				ConfigFile: tc.configFile,
				Postgres:   pgFn,
				Telemetry:  telFn,
				Run:        tc.run,
			}
			code := cmd.execute(t.Context(), tc.args, &stderr)
			gotStderr := stderr.String()
			if code != 1 {
				t.Fatalf("execute returned %d, want 1 (stderr=%q)", code, gotStderr)
			}
			if gotStderr != tc.wantStderr {
				t.Fatalf("stderr = %q, want %q", gotStderr, tc.wantStderr)
			}
			for _, forbidden := range []string{secretMarker, "worker-secret-pass-canary", "flag provided", "Usage of"} {
				if strings.Contains(gotStderr, forbidden) {
					t.Fatalf("stderr leaked %q: %q", forbidden, gotStderr)
				}
			}
		})
	}
}

func TestExecuteDrainTimeoutSkipsCleanupAndWritesReason(t *testing.T) {
	pgFn := func(c *Config) postgres.Config { return c.Postgres }
	telFn := func(c *Config) *telemetry.Config { return c.Telemetry }

	t.Run("skips_pool_close_and_metrics_unregister", func(t *testing.T) {
		isolateWorkerTelemetry(t)
		addr, caPath, passPath := writeTestPGFixture(t)
		cfgFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, "")

		var poolRef *pgxpool.Pool
		t.Cleanup(func() {
			if poolRef != nil {
				poolRef.Close()
			}
		})
		reader := sdkmetric.NewManualReader()
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		t.Cleanup(func() { _ = mp.Shutdown(context.WithoutCancel(t.Context())) })

		var unregistered atomic.Bool
		otel.SetMeterProvider(&spyMeterProvider{
			MeterProvider: mp,
			onUnregister:  func() { unregistered.Store(true) },
		})

		var stderr bytes.Buffer
		code := (Command[Config]{
			Owner:      "orders",
			ConfigFile: cfgFile,
			Postgres:   pgFn,
			Telemetry:  telFn,
			Run: func(_ context.Context, pool *pgxpool.Pool, _ Config) error {
				poolRef = pool
				return fmt.Errorf("worker drain: %w", ErrDrainTimeout)
			},
		}).execute(t.Context(), []string{"-f", cfgFile}, &stderr)
		if code != 1 {
			t.Fatalf("execute returned %d, want 1", code)
		}
		if stderr.String() != "orders jobs failed job_drain_timeout\n" {
			t.Fatalf("stderr = %q, want %q", stderr.String(), "orders jobs failed job_drain_timeout\n")
		}
		if poolRef == nil || postgrestest.IsClosedPool(t.Context(), poolRef) {
			t.Fatal("pool must remain open on ErrDrainTimeout")
		}
		if unregistered.Load() {
			t.Fatal("pool metric registration was unregistered on ErrDrainTimeout")
		}
		if after := collectPoolMetricNames(t, reader); !after["db_pool_connections"] {
			t.Fatalf("expected pool metrics to remain active on ErrDrainTimeout, got %v", after)
		}
	})

	t.Run("skips_telemetry_shutdown_flush", func(t *testing.T) {
		isolateWorkerTelemetry(t)
		addr, caPath, passPath := writeTestPGFixture(t)

		var ignoreExports atomic.Bool
		var sawExport atomic.Bool
		endpoint, collectorCA := startWorkerCollector(t, func(w http.ResponseWriter, r *http.Request) {
			if !ignoreExports.Load() {
				sawExport.Store(true)
			}
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusOK)
		})
		telYAML := fmt.Sprintf("Telemetry:\n  Enabled: true\n  Endpoint: %s\n  CAFile: %s\n  SampleRatio: 1\n  ExportIntervalMs: 60000\n", endpoint, collectorCA)
		cfgFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, telYAML)

		var poolRef *pgxpool.Pool
		var stderr bytes.Buffer
		code := (Command[Config]{
			Owner:      "orders",
			ConfigFile: cfgFile,
			Postgres:   pgFn,
			Telemetry:  telFn,
			Run: func(ctx context.Context, pool *pgxpool.Pool, _ Config) error {
				poolRef = pool
				spanCtx, span := otel.Tracer(jobtelemetry.ScopeName).Start(ctx, "worker.drain.timeout.probe")
				span.SetStatus(otelcodes.Error, ErrDrainTimeout.Error())
				span.End()
				jobstest.EmitAttemptMetrics(spanCtx)
				return ErrDrainTimeout
			},
		}).execute(t.Context(), []string{"-f", cfgFile}, &stderr)
		if poolRef != nil {
			t.Cleanup(poolRef.Close)
		}
		tp := otel.GetTracerProvider()
		mp := otel.GetMeterProvider()
		t.Cleanup(func() {
			ignoreExports.Store(true)
			shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), time.Second)
			defer cancel()
			if sdkTP, ok := tp.(*sdktrace.TracerProvider); ok {
				_ = sdkTP.Shutdown(shutdownCtx)
			}
			if sdkMP, ok := mp.(*sdkmetric.MeterProvider); ok {
				_ = sdkMP.Shutdown(shutdownCtx)
			}
		})
		if code != 1 {
			t.Fatalf("execute returned %d, want 1", code)
		}
		if stderr.String() != "orders jobs failed job_drain_timeout\n" {
			t.Fatalf("stderr = %q, want %q", stderr.String(), "orders jobs failed job_drain_timeout\n")
		}
		if poolRef == nil || postgrestest.IsClosedPool(t.Context(), poolRef) {
			t.Fatal("pool must remain open on ErrDrainTimeout")
		}
		if sawExport.Load() {
			t.Fatal("telemetry shutdown flushed on ErrDrainTimeout")
		}
	})
}

func TestMainSubprocessGuards(t *testing.T) {
	if mode := os.Getenv("JOBS_CMD_TEST_MODE"); mode != "" {
		origArgs := os.Args
		t.Cleanup(func() { os.Args = origArgs })
		cfgPath := os.Getenv("JOBS_CMD_TEST_CONFIG")
		switch mode {
		case "main_nil_run":
			os.Args = []string{"worker", "-f", cfgPath}
			Main("orders", cfgPath, nil)
		case "main_with_unknown_flag":
			os.Args = []string{"worker", "--" + os.Getenv("JOBS_CMD_TEST_MARKER") + "=leak"}
			Command[Config]{
				Owner:      "orders",
				ConfigFile: cfgPath,
				Postgres:   func(c *Config) postgres.Config { return c.Postgres },
				Telemetry:  func(c *Config) *telemetry.Config { return c.Telemetry },
				Run:        func(context.Context, *pgxpool.Pool, Config) error { return nil },
			}.Main()
		case "main_with_drain_timeout":
			os.Args = []string{"worker", "-f", cfgPath}
			Command[Config]{
				Owner:      "orders",
				ConfigFile: cfgPath,
				Postgres:   func(c *Config) postgres.Config { return c.Postgres },
				Telemetry:  func(c *Config) *telemetry.Config { return c.Telemetry },
				Run:        func(context.Context, *pgxpool.Pool, Config) error { return ErrDrainTimeout },
			}.Main()
		}
		return
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	addr, caPath, passPath := writeTestPGFixture(t)
	validFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, "")
	const marker = "SECRET_SUBPROC_FLAG_CANARY"

	for _, tc := range []struct {
		name       string
		mode       string
		wantStderr string
	}{
		{"main_nil_run", "main_nil_run", "orders jobs failed job_registry_invalid\n"},
		{"main_with_unknown_flag", "main_with_unknown_flag", "orders jobs failed worker_config_invalid\n"},
		{"main_with_drain_timeout", "main_with_drain_timeout", "orders jobs failed job_drain_timeout\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestMainSubprocessGuards$")
			cmd.Env = append(os.Environ(),
				"JOBS_CMD_TEST_MODE="+tc.mode,
				"JOBS_CMD_TEST_CONFIG="+validFile,
				"JOBS_CMD_TEST_MARKER="+marker,
			)
			var stdout, stderr bytes.Buffer
			cmd.Stdout = &stdout
			cmd.Stderr = &stderr
			runErr := cmd.Run()
			if runErr == nil || cmd.ProcessState.ExitCode() != 1 {
				t.Fatalf("%s exited err=%v code=%d stderr=%q", tc.name, runErr, cmd.ProcessState.ExitCode(), stderr.String())
			}
			if stderr.String() != tc.wantStderr {
				t.Fatalf("%s stderr = %q, want %q", tc.name, stderr.String(), tc.wantStderr)
			}
			if strings.Contains(stdout.String()+stderr.String(), marker) ||
				strings.Contains(stderr.String(), "flag provided") ||
				strings.Contains(stderr.String(), "Usage of") {
				t.Fatalf("%s leaked flag details: stdout=%q stderr=%q", tc.name, stdout.String(), stderr.String())
			}
		})
	}
}
