package jobs

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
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
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

func saveOTelGlobals(t *testing.T) {
	t.Helper()
	prevTP := otel.GetTracerProvider()
	prevMP := otel.GetMeterProvider()
	prevProp := otel.GetTextMapPropagator()
	prevWriter := logx.Reset()
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetMeterProvider(prevMP)
		otel.SetTextMapPropagator(prevProp)
		logx.SetWriter(prevWriter)
	})
}

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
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
	for _, entry := range os.Environ() {
		if key, _, _ := strings.Cut(entry, "="); strings.HasPrefix(key, "PG") {
			t.Setenv(key, "")
			if err := os.Unsetenv(key); err != nil {
				t.Fatal(err)
			}
		}
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	caPath = filepath.Join(dir, "ca.pem")
	passPath = filepath.Join(dir, "password")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(passPath, []byte("worker-secret-pass-canary\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr = ln.Addr().String()
	_ = ln.Close()
	return addr, caPath, passPath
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

func isClosedPool(pool *pgxpool.Pool) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	conn, err := pool.Acquire(ctx)
	if conn != nil {
		conn.Release()
		return false
	}
	return err != nil && strings.Contains(err.Error(), "closed pool")
}

func collectPoolMetricNames(t *testing.T, reader *sdkmetric.ManualReader) map[string]bool {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	names := make(map[string]bool)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if strings.HasPrefix(m.Name, "db_pool_") {
				names[m.Name] = true
			}
		}
	}
	return names
}

func startBlackholeCollector(t *testing.T) (endpoint, caFile string) {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	srv.StartTLS()
	caFile = filepath.Join(t.TempDir(), "collector-ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	srv.Close()

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan net.Conn, 32)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepted <- c
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		for {
			select {
			case c := <-accepted:
				_ = c.Close()
			default:
				return
			}
		}
	})
	return ln.Addr().String(), caFile
}

func TestServeWithRejectsInvalidConfigAndNilHooks(t *testing.T) {
	type custom struct {
		Postgres postgres.Config
		Extra    string
	}
	pgFn := func(c *custom) postgres.Config { return c.Postgres }
	runFn := func(context.Context, *pgxpool.Pool, custom) error { return nil }

	if err := serveWith[custom](t.Context(), "test", "missing.yaml", nil, NoTelemetry[custom], runFn); !errors.Is(err, ErrRegistry) {
		t.Fatalf("nil pg returned %v, want ErrRegistry", err)
	}
	if err := serveWith[custom](t.Context(), "test", "missing.yaml", pgFn, nil, runFn); !errors.Is(err, ErrRegistry) {
		t.Fatalf("nil telemetry selector returned %v, want ErrRegistry", err)
	}
	if err := serveWith[custom](t.Context(), "test", "missing.yaml", pgFn, NoTelemetry[custom], nil); !errors.Is(err, ErrRegistry) {
		t.Fatalf("nil run returned %v, want ErrRegistry", err)
	}

	file := filepath.Join(t.TempDir(), "worker.yaml")
	if err := os.WriteFile(file, []byte("Postgres:\n  Address: 127.0.0.1:5432\nUnknown: value\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := serveWith(t.Context(), "test", file, pgFn, NoTelemetry, runFn)
	if !errors.Is(err, ErrConfig) {
		t.Fatalf("unknown YAML field returned %v, want ErrConfig", err)
	}

	strayTelemetry := filepath.Join(t.TempDir(), "stray.yaml")
	if err := os.WriteFile(strayTelemetry, []byte("Postgres:\n  Address: 127.0.0.1:5432\nTelemetry:\n  Enabled: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := serveWith(t.Context(), "test", strayTelemetry, pgFn, NoTelemetry, runFn); !errors.Is(err, ErrConfig) {
		t.Fatalf("telemetry block on telemetry-free config returned %v, want ErrConfig", err)
	}

	validFile := filepath.Join(t.TempDir(), "valid.yaml")
	if err := os.WriteFile(validFile, []byte("Postgres:\n  Address: 127.0.0.1:5432\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := serveWith(canceled, "test", validFile,
		pgFn,
		NoTelemetry,
		func(context.Context, *pgxpool.Pool, custom) error {
			t.Fatal("run entered on pre-canceled context")
			return nil
		},
	); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled serveWith returned %v, want context.Canceled", err)
	}
	expired, expireCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer expireCancel()
	if err := serveWith(expired, "test", validFile,
		pgFn,
		NoTelemetry,
		func(context.Context, *pgxpool.Pool, custom) error {
			t.Fatal("run entered on pre-expired context")
			return nil
		},
	); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pre-expired serveWith returned %v, want context.DeadlineExceeded", err)
	}
}

func TestServeWithTelemetrySelectionAndValidation(t *testing.T) {
	saveOTelGlobals(t)
	addr, caPath, passPath := writeTestPGFixture(t)

	t.Run("invalid_enabled_telemetry_rejected_before_run", func(t *testing.T) {
		type workerCfg struct {
			Postgres  postgres.Config
			Telemetry *telemetry.Config
		}
		cfgFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, "Telemetry:\n  Enabled: true\n  Endpoint: https://bad.example.test:4318\n  SampleRatio: 1\n")
		entered := false
		err := serveWith(t.Context(), "orders", cfgFile,
			func(c *workerCfg) postgres.Config { return c.Postgres },
			func(c *workerCfg) *telemetry.Config { return c.Telemetry },
			func(context.Context, *pgxpool.Pool, workerCfg) error {
				entered = true
				return nil
			},
		)
		if !errors.Is(err, telemetry.ErrConfig) {
			t.Fatalf("invalid enabled telemetry returned %v, want telemetry.ErrConfig", err)
		}
		if entered {
			t.Fatal("run entered despite invalid enabled telemetry config")
		}
	})

	t.Run("absent_or_disabled_telemetry_runs_without_collector", func(t *testing.T) {
		type workerCfg struct {
			Postgres  postgres.Config
			Telemetry *telemetry.Config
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
				err := serveWith(t.Context(), "orders", cfgFile,
					func(c *workerCfg) postgres.Config { return c.Postgres },
					func(c *workerCfg) *telemetry.Config { return c.Telemetry },
					func(_ context.Context, pool *pgxpool.Pool, _ workerCfg) error {
						entered = true
						if pool == nil {
							t.Fatal("nil pool passed to run")
						}
						return nil
					},
				)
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
			Postgres postgres.Config
		}
		cfgFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, "")
		entered := false
		err := serveWith(t.Context(), "orders", cfgFile,
			func(c *workerCfg) postgres.Config { return c.Postgres },
			NoTelemetry,
			func(_ context.Context, pool *pgxpool.Pool, _ workerCfg) error {
				entered = true
				if pool == nil {
					t.Fatal("nil pool passed to run")
				}
				return nil
			},
		)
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
		err := serveWith(ctx, "orders", cfgFile,
			func(c *Config) postgres.Config { return c.Postgres },
			func(c *Config) *telemetry.Config {
				cancel()
				return c.Telemetry
			},
			func(context.Context, *pgxpool.Pool, Config) error {
				t.Fatal("run entered after mid-startup cancellation")
				return nil
			},
		)
		if !errors.Is(err, context.Canceled) || errors.Is(err, telemetry.ErrConfig) {
			t.Fatalf("mid-startup cancel across telemetry.Start returned %v, want context.Canceled", err)
		}
		if StartupReason(err) != "startup_canceled" {
			t.Fatalf("StartupReason(%v) = %q, want startup_canceled", err, StartupReason(err))
		}
	})
}

func TestServeWithCleanupOrderObservationStopAndErrorPreservation(t *testing.T) {
	addr, caPath, passPath := writeTestPGFixture(t)
	cfgFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, "")

	cases := []struct {
		name    string
		runErr  error
		wantErr error
	}{
		{"normal_return", nil, nil},
		{"partial_init_access_error", ErrAccess, ErrAccess},
		{"partial_init_canceled", context.Canceled, context.Canceled},
		{"partial_init_deadline", context.DeadlineExceeded, context.DeadlineExceeded},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			saveOTelGlobals(t)
			reader := sdkmetric.NewManualReader()
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

			var poolRef *pgxpool.Pool
			unregistered := false
			poolClosedAtUnregister := false
			otel.SetMeterProvider(&spyMeterProvider{
				MeterProvider: mp,
				onUnregister: func() {
					unregistered = true
					if poolRef != nil {
						poolClosedAtUnregister = isClosedPool(poolRef)
					}
				},
			})

			var observedDuringRun map[string]bool
			err := serveWith(t.Context(), "orders", cfgFile,
				func(c *Config) postgres.Config { return c.Postgres },
				func(c *Config) *telemetry.Config { return c.Telemetry },
				func(_ context.Context, pool *pgxpool.Pool, _ Config) error {
					poolRef = pool
					observedDuringRun = collectPoolMetricNames(t, reader)
					return tc.runErr
				},
			)
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("serveWith returned %v, want nil", err)
				}
			} else if !errors.Is(err, tc.wantErr) {
				t.Fatalf("serveWith returned %v, want %v", err, tc.wantErr)
			}
			for _, wantMetric := range []string{"db_pool_connections", "db_pool_acquire_canceled_total", "db_pool_empty_wait_seconds_total"} {
				if !observedDuringRun[wantMetric] {
					t.Fatalf("missing pool metric %s during run (got %v)", wantMetric, observedDuringRun)
				}
			}
			if !unregistered {
				t.Fatal("ObservePool callback was not unregistered on exit")
			}
			if poolClosedAtUnregister {
				t.Fatal("pool.Close ran before stopPoolMetrics unregistered the callback")
			}
			if poolRef == nil || !isClosedPool(poolRef) {
				t.Fatal("pool was not closed on exit")
			}
			if after := collectPoolMetricNames(t, reader); len(after) != 0 {
				t.Fatalf("pool metrics still emitted after serveWith exit: %v", after)
			}
		})
	}
}

func TestServeWithTelemetryFlushOrderAndBoundedOutageShutdown(t *testing.T) {
	t.Run("pool_closes_before_telemetry_shutdown_flush", func(t *testing.T) {
		saveOTelGlobals(t)
		addr, caPath, passPath := writeTestPGFixture(t)

		var (
			mu               sync.Mutex
			poolRef          *pgxpool.Pool
			runReturned      atomic.Bool
			flushSawOpenPool bool
			flushRequests    int
			tracePayloads    [][]byte
			metricPayloads   [][]byte
		)
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			mu.Lock()
			if runReturned.Load() {
				flushRequests++
				if poolRef != nil && !isClosedPool(poolRef) {
					flushSawOpenPool = true
				}
			}
			switch r.URL.Path {
			case "/v1/traces":
				tracePayloads = append(tracePayloads, append([]byte(nil), body...))
			case "/v1/metrics":
				metricPayloads = append(metricPayloads, append([]byte(nil), body...))
			}
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		}))
		srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
		srv.StartTLS()
		t.Cleanup(srv.Close)

		collectorCA := filepath.Join(t.TempDir(), "collector-ca.pem")
		if err := os.WriteFile(collectorCA, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
			t.Fatal(err)
		}
		endpoint := strings.TrimPrefix(srv.URL, "https://")
		telYAML := fmt.Sprintf("Telemetry:\n  Enabled: true\n  Endpoint: %s\n  CAFile: %s\n  SampleRatio: 1\n  ExportIntervalMs: 60000\n", endpoint, collectorCA)
		cfgFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, telYAML)

		err := serveWith(t.Context(), "orders", cfgFile,
			func(c *Config) postgres.Config { return c.Postgres },
			func(c *Config) *telemetry.Config { return c.Telemetry },
			func(ctx context.Context, pool *pgxpool.Pool, _ Config) error {
				mu.Lock()
				poolRef = pool
				mu.Unlock()
				_, span := otel.Tracer(jobScopeName).Start(ctx, "worker.shutdown.probe")
				span.End()
				jobInstruments().attempts.Add(ctx, 1)
				runReturned.Store(true)
				return nil
			},
		)
		if err != nil {
			t.Fatalf("serveWith returned %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if flushRequests == 0 {
			t.Fatal("expected telemetry shutdown flush requests to reach collector")
		}
		if flushSawOpenPool {
			t.Fatal("pool was still open during telemetry shutdown flush")
		}
		if len(tracePayloads) == 0 || len(metricPayloads) == 0 {
			t.Fatalf("expected exported traces (%d) and metrics (%d)", len(tracePayloads), len(metricPayloads))
		}
		foundServiceTrace := false
		for _, raw := range tracePayloads {
			var req coltracepb.ExportTraceServiceRequest
			if err := proto.Unmarshal(raw, &req); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(req.String(), "worker-secret-pass-canary") {
				t.Fatal("trace payload leaked worker password canary")
			}
			for _, rs := range req.GetResourceSpans() {
				for _, attr := range rs.GetResource().GetAttributes() {
					if attr.GetKey() == "service.name" && attr.GetValue().GetStringValue() == "orders-jobs" {
						foundServiceTrace = true
					}
				}
			}
		}
		if !foundServiceTrace {
			t.Fatal("exported traces missing service.name=orders-jobs")
		}
		foundServiceMetric := false
		for _, raw := range metricPayloads {
			var req colmetricspb.ExportMetricsServiceRequest
			if err := proto.Unmarshal(raw, &req); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(req.String(), "worker-secret-pass-canary") {
				t.Fatal("metric payload leaked worker password canary")
			}
			for _, rm := range req.GetResourceMetrics() {
				for _, attr := range rm.GetResource().GetAttributes() {
					if attr.GetKey() == "service.name" && attr.GetValue().GetStringValue() == "orders-jobs" {
						foundServiceMetric = true
					}
				}
			}
		}
		if !foundServiceMetric {
			t.Fatal("exported metrics missing service.name=orders-jobs")
		}
	})

	t.Run("partial_init_postgres_error_bounds_blackhole_shutdown_and_preserves_error", func(t *testing.T) {
		saveOTelGlobals(t)
		var logs syncLogBuffer
		logx.SetWriter(logx.NewWriter(&logs))

		addr, caPath, _ := writeTestPGFixture(t)
		endpoint, collectorCA := startBlackholeCollector(t)
		telYAML := fmt.Sprintf("Telemetry:\n  Enabled: true\n  Endpoint: %s\n  CAFile: %s\n  SampleRatio: 1\n  ExportIntervalMs: 100\n", endpoint, collectorCA)
		missingPass := filepath.Join(t.TempDir(), "missing-password")
		cfgFile := writeWorkerYAML(t, "orders", addr, caPath, missingPass, telYAML)

		start := time.Now()
		err := serveWith(t.Context(), "orders", cfgFile,
			func(c *Config) postgres.Config { return c.Postgres },
			func(c *Config) *telemetry.Config { return c.Telemetry },
			func(context.Context, *pgxpool.Pool, Config) error {
				t.Fatal("run entered despite invalid postgres config")
				return nil
			},
		)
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

	t.Run("partial_init_run_error_bounds_blackhole_shutdown_and_preserves_error", func(t *testing.T) {
		saveOTelGlobals(t)
		var logs syncLogBuffer
		logx.SetWriter(logx.NewWriter(&logs))

		addr, caPath, passPath := writeTestPGFixture(t)
		endpoint, collectorCA := startBlackholeCollector(t)
		telYAML := fmt.Sprintf("Telemetry:\n  Enabled: true\n  Endpoint: %s\n  CAFile: %s\n  SampleRatio: 1\n  ExportIntervalMs: 100\n", endpoint, collectorCA)
		cfgFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, telYAML)

		var poolRef *pgxpool.Pool
		start := time.Now()
		err := serveWith(t.Context(), "orders", cfgFile,
			func(c *Config) postgres.Config { return c.Postgres },
			func(c *Config) *telemetry.Config { return c.Telemetry },
			func(ctx context.Context, pool *pgxpool.Pool, _ Config) error {
				poolRef = pool
				spanCtx, span := otel.Tracer(jobScopeName).Start(ctx, "worker.outage.probe")
				span.SetStatus(otelcodes.Error, ErrAccess.Error())
				span.End()
				jobInstruments().attempts.Add(spanCtx, 1)
				return ErrAccess
			},
		)
		elapsed := time.Since(start)
		if !errors.Is(err, ErrAccess) {
			t.Fatalf("partial init run failure returned %v, want ErrAccess", err)
		}
		if poolRef == nil || !isClosedPool(poolRef) {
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
	saveOTelGlobals(t)
	addr, caPath, passPath := writeTestPGFixture(t)
	const secretMarker = "SECRET_CONFIG_CANARY_8842"

	invalidTelFile := writeWorkerYAML(t, "orders", addr, caPath, passPath,
		"Telemetry:\n  Enabled: true\n  Endpoint: https://"+secretMarker+".test:4318\n  CAFile: /"+secretMarker+"/ca.pem\n  SampleRatio: 1\n")
	invalidPGFile := writeWorkerYAML(t, "orders", addr, caPath, filepath.Join(t.TempDir(), secretMarker+"-missing-pass"), "")
	invalidYAMLFile := filepath.Join(t.TempDir(), "bad.yaml")
	if err := os.WriteFile(invalidYAMLFile, []byte("Postgres:\n  Address: 127.0.0.1:5432\n"+secretMarker+": leak\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	validFile := writeWorkerYAML(t, "orders", addr, caPath, passPath, "")

	pgFn := func(c *Config) postgres.Config { return c.Postgres }
	telFn := func(c *Config) *telemetry.Config { return c.Telemetry }

	cases := []struct {
		name       string
		args       []string
		defaultCfg string
		tel        func(*Config) *telemetry.Config
		run        func(context.Context, *pgxpool.Pool, Config) error
		wantStderr string
	}{
		{
			name:       "invalid_enabled_telemetry",
			args:       []string{"-f", invalidTelFile},
			defaultCfg: validFile,
			tel:        telFn,
			run:        func(context.Context, *pgxpool.Pool, Config) error { return nil },
			wantStderr: "orders jobs failed worker_config_invalid\n",
		},
		{
			name:       "invalid_postgres_config",
			args:       []string{"-f", invalidPGFile},
			defaultCfg: validFile,
			tel:        telFn,
			run:        func(context.Context, *pgxpool.Pool, Config) error { return nil },
			wantStderr: "orders jobs failed worker_config_invalid\n",
		},
		{
			name:       "invalid_yaml_field",
			args:       []string{"-f", invalidYAMLFile},
			defaultCfg: validFile,
			tel:        telFn,
			run:        func(context.Context, *pgxpool.Pool, Config) error { return nil },
			wantStderr: "orders jobs failed worker_config_invalid\n",
		},
		{
			name:       "extra_positional_arg",
			args:       []string{"-f", validFile, secretMarker},
			defaultCfg: validFile,
			tel:        telFn,
			run:        func(context.Context, *pgxpool.Pool, Config) error { return nil },
			wantStderr: "orders jobs failed worker_config_invalid\n",
		},
		{
			name:       "unknown_flag_name_redacted",
			args:       []string{"--" + secretMarker + "=leak"},
			defaultCfg: validFile,
			tel:        telFn,
			run:        func(context.Context, *pgxpool.Pool, Config) error { return nil },
			wantStderr: "orders jobs failed worker_config_invalid\n",
		},
		{
			name:       "duplicate_f_flag_rejected",
			args:       []string{"-f", validFile, "-f", secretMarker},
			defaultCfg: validFile,
			tel:        telFn,
			run:        func(context.Context, *pgxpool.Pool, Config) error { return nil },
			wantStderr: "orders jobs failed worker_config_invalid\n",
		},
		{
			name:       "blank_f_flag_rejected",
			args:       []string{"-f", "   "},
			defaultCfg: validFile,
			tel:        telFn,
			run:        func(context.Context, *pgxpool.Pool, Config) error { return nil },
			wantStderr: "orders jobs failed worker_config_invalid\n",
		},
		{
			name:       "nil_telemetry_selector",
			args:       []string{"-f", validFile},
			defaultCfg: validFile,
			tel:        nil,
			run:        func(context.Context, *pgxpool.Pool, Config) error { return nil },
			wantStderr: "orders jobs failed job_registry_invalid\n",
		},
		{
			name:       "nil_run",
			args:       []string{"-f", validFile},
			defaultCfg: validFile,
			tel:        telFn,
			run:        nil,
			wantStderr: "orders jobs failed job_registry_invalid\n",
		},
		{
			name:       "access_failure_preserves_reason",
			args:       []string{"-f", validFile},
			defaultCfg: validFile,
			tel:        telFn,
			run:        func(context.Context, *pgxpool.Pool, Config) error { return ErrAccess },
			wantStderr: "orders jobs failed job_access_check_failed\n",
		},
	}

	captureOSSStderr := func(t *testing.T, fn func() int) (int, string) {
		t.Helper()
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		orig := os.Stderr
		os.Stderr = w
		var out bytes.Buffer
		done := make(chan struct{})
		go func() {
			_, _ = io.Copy(&out, r)
			close(done)
		}()
		code := fn()
		_ = w.Close()
		os.Stderr = orig
		<-done
		_ = r.Close()
		return code, out.String()
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, gotStderr := captureOSSStderr(t, func() int {
				return execute(t.Context(), tc.args, nil, "orders", tc.defaultCfg, pgFn, tc.tel, tc.run)
			})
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
			MainWith("orders", cfgPath, time.Second,
				func(c *Config) postgres.Config { return c.Postgres },
				func(c *Config) *telemetry.Config { return c.Telemetry },
				func(context.Context, *pgxpool.Pool, Config) error { return nil },
			)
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
