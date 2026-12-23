package relay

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

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/internal/platform/event"
	broker "example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
)

func testBinding() event.Binding {
	return event.Binding{
		Subject: "orders.drafted.v1",
		Source:  "urn:orders",
		Type:    "example.orders.drafted.v1",
		Schema:  "urn:orders:drafted:v1",
	}
}

func noopCheckAccess(context.Context, *pgxpool.Pool) error { return nil }

func noopAuthorize(context.Context, *pgxpool.Pool, int64, outbox.PublishEventV1) error { return nil }

func noopPublish(context.Context, string, *nats.Msg) (*jetstream.PubAck, error) { return nil, nil }

func validRunner() Runner {
	return Runner{
		Owner:       "orders",
		ServiceName: "orders-worker",
		CheckAccess: noopCheckAccess,
		Authorize:   noopAuthorize,
		Register:    SingleQueue(1),
	}
}

func isolateRelayTelemetry(t *testing.T) {
	t.Helper()
	prevTP := otel.GetTracerProvider()
	prevMP := otel.GetMeterProvider()
	prevProp := otel.GetTextMapPropagator()
	prevWriter := logx.Reset()
	otel.SetMeterProvider(noop.NewMeterProvider())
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
	if err := os.WriteFile(passPath, []byte("relay-secret-pass-canary\n"), 0o600); err != nil {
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

func validPGConfig(owner, addr, caPath, passPath string) postgres.Config {
	return postgres.Config{
		Address:      addr,
		Database:     owner,
		User:         owner + "_worker",
		PasswordFile: passPath,
		CAFile:       caPath,
		MaxConns:     1,
	}
}

func writeRelayYAML(t *testing.T, owner, addr, caPath, passPath, extra string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "relay.yaml")
	content := fmt.Sprintf(`Postgres:
  Address: %s
  Database: %s
  User: %s_worker
  PasswordFile: %s
  CAFile: %s
  MaxConns: 1
JetStream:
  URL: tls://127.0.0.1:4222
  CAFile: %s
  CertFile: %s
  KeyFile: %s
  InboxPrefix: _INBOX.%s_pub
%s`, addr, owner, owner, passPath, caPath, caPath, caPath, passPath, owner, extra)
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

func startRelayCollector(t *testing.T, handler http.HandlerFunc) (endpoint, caFile string) {
	t.Helper()
	srv := httptest.NewUnstartedServer(handler)
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	caFile = filepath.Join(t.TempDir(), "collector-ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return strings.TrimPrefix(srv.URL, "https://"), caFile
}

func startBlackholeCollector(t *testing.T) (endpoint, caFile string) {
	t.Helper()
	done := t.Context().Done()
	return startRelayCollector(t, func(http.ResponseWriter, *http.Request) {
		<-done
	})
}

func cleanPGEnv(env []string) []string {
	out := make([]string, 0, len(env))
	for _, entry := range env {
		if !strings.HasPrefix(entry, "PG") {
			out = append(out, entry)
		}
	}
	return out
}

func TestMain(m *testing.M) {
	switch os.Getenv("OUTBOX_RELAY_TEST_MAIN") {
	case "invalid_spec":
		os.Args = []string{"relay"}
		(Runner{}).Main(os.Getenv("OUTBOX_RELAY_TEST_DEFAULT_CONFIG"))
		return
	case "unknown_flag":
		os.Args = []string{"relay", "--" + os.Getenv("OUTBOX_RELAY_TEST_MARKER") + "=leak"}
		validRunner().Main(os.Getenv("OUTBOX_RELAY_TEST_DEFAULT_CONFIG"))
		return
	case "extra_args":
		os.Args = []string{"relay", "-f", os.Getenv("OUTBOX_RELAY_TEST_CONFIG"), os.Getenv("OUTBOX_RELAY_TEST_MARKER")}
		validRunner().Main(os.Getenv("OUTBOX_RELAY_TEST_DEFAULT_CONFIG"))
		return
	case "default_config":
		os.Args = []string{"relay"}
		r := validRunner()
		r.CheckAccess = func(context.Context, *pgxpool.Pool) error { return jobs.ErrAccess }
		r.Main(os.Getenv("OUTBOX_RELAY_TEST_DEFAULT_CONFIG"))
		return
	case "flag_f_config":
		os.Args = []string{"relay", "-f", os.Getenv("OUTBOX_RELAY_TEST_CONFIG")}
		r := validRunner()
		r.CheckAccess = func(context.Context, *pgxpool.Pool) error { return jobs.ErrAccess }
		r.Main(os.Getenv("OUTBOX_RELAY_TEST_DEFAULT_CONFIG"))
		return
	}
	os.Exit(m.Run())
}

func TestRunnerValidationAndRoutesSnapshot(t *testing.T) {
	checkCalls := 0
	countingCheck := func(context.Context, *pgxpool.Pool) error {
		checkCalls++
		return nil
	}
	registerCalls := 0
	countingRegister := func(w *Worker) *jobs.Registry {
		registerCalls++
		return SingleQueue(1)(w)
	}
	validRoutes := outbox.Routes{testBinding(): "ORDERS"}

	badProcessSpecs := []struct {
		name string
		r    Runner
	}{
		{"zero_value", Runner{}},
		{"missing_owner", Runner{ServiceName: "orders-worker", Routes: validRoutes, Register: countingRegister}},
		{"padded_owner", Runner{Owner: " orders ", ServiceName: "orders-worker", Routes: validRoutes, Register: countingRegister}},
		{"invalid_service_name", Runner{Owner: "orders", ServiceName: "Bad Name", Routes: validRoutes, Register: countingRegister}},
		{"too_long_service_name", Runner{Owner: "orders", ServiceName: strings.Repeat("a", 65), Routes: validRoutes, Register: countingRegister}},
		{"missing_register", Runner{Owner: "orders", ServiceName: "orders-worker", Routes: validRoutes}},
		{"single_queue_zero", Runner{Owner: "orders", ServiceName: "orders-worker", Routes: validRoutes, Register: SingleQueue(0)}},
		{"single_queue_negative", Runner{Owner: "orders", ServiceName: "orders-worker", Routes: validRoutes, Register: SingleQueue(-2)}},
		{"neither_routes_nor_custom", Runner{Owner: "orders", ServiceName: "orders-worker", Register: countingRegister}},
		{"both_routes_and_check_access", Runner{Owner: "orders", ServiceName: "orders-worker", Routes: validRoutes, CheckAccess: countingCheck, Register: countingRegister}},
		{"both_routes_and_authorize", Runner{Owner: "orders", ServiceName: "orders-worker", Routes: validRoutes, Authorize: noopAuthorize, Register: countingRegister}},
		{"empty_routes", Runner{Owner: "orders", ServiceName: "orders-worker", Routes: outbox.Routes{}, Register: countingRegister}},
		{"invalid_route_binding", Runner{Owner: "orders", ServiceName: "orders-worker", Routes: outbox.Routes{{}: "ORDERS"}, Register: countingRegister}},
		{"empty_route_destination", Runner{Owner: "orders", ServiceName: "orders-worker", Routes: outbox.Routes{testBinding(): ""}, Register: countingRegister}},
		{"dotted_route_destination", Runner{Owner: "orders", ServiceName: "orders-worker", Routes: outbox.Routes{testBinding(): "ORDERS.BAD"}, Register: countingRegister}},
		{"wildcard_route_destination", Runner{Owner: "orders", ServiceName: "orders-worker", Routes: outbox.Routes{testBinding(): "ORDERS*"}, Register: countingRegister}},
		{"spaced_route_destination", Runner{Owner: "orders", ServiceName: "orders-worker", Routes: outbox.Routes{testBinding(): "ORDERS 1"}, Register: countingRegister}},
		{"missing_check_access", Runner{Owner: "orders", ServiceName: "orders-worker", Authorize: noopAuthorize, Register: countingRegister}},
		{"missing_authorize", Runner{Owner: "orders", ServiceName: "orders-worker", CheckAccess: countingCheck, Register: countingRegister}},
	}
	for _, tc := range badProcessSpecs {
		t.Run("process/"+tc.name, func(t *testing.T) {
			if err := tc.r.Run(t.Context(), Config{}); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("Run(%s) = %v, want jobs.ErrRegistry", tc.name, err)
			}
		})
	}
	if checkCalls != 0 || registerCalls != 0 {
		t.Fatalf("callbacks invoked on invalid specs: check=%d register=%d", checkCalls, registerCalls)
	}

	t.Run("routes_map_is_cloned_on_resolve", func(t *testing.T) {
		pool, err := pgxpool.New(t.Context(), "postgres://127.0.0.1:1/orders?sslmode=disable")
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()

		routes := outbox.Routes{testBinding(): "ORDERS"}
		r := Runner{
			Owner:       "orders",
			ServiceName: "orders-worker",
			Routes:      routes,
			Register:    SingleQueue(1),
		}
		checkAccess, authorize, err := r.resolveProcess()
		if err != nil || checkAccess == nil || authorize == nil {
			t.Fatalf("resolveProcess valid routes = %v", err)
		}
		delete(routes, testBinding())
		routes[testBinding()] = "TAMPERED"
		msg, err := testBinding().Encode("019b9523-d718-7871-9e50-8abedb47bcb7", "1", 1, time.Now(), []byte{10, 1, 65})
		if err != nil {
			t.Fatal(err)
		}
		tamperedPub, err := outbox.New("TAMPERED", msg)
		if err != nil {
			t.Fatal(err)
		}
		if err := authorize(t.Context(), pool, 1, tamperedPub); !errors.Is(err, outbox.ErrInvalid) {
			t.Fatalf("mutated caller route map accepted TAMPERED destination: %v", err)
		}
		origPub, err := outbox.New("ORDERS", msg)
		if err != nil {
			t.Fatal(err)
		}
		origCtx, origCancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer origCancel()
		if err := authorize(origCtx, pool, 1, origPub); err == nil || errors.Is(err, outbox.ErrInvalid) {
			t.Fatalf("cloned ORDERS route was lost after caller map mutation: %v", err)
		}
	})
}

func TestRunWithPublisherFailClosedAndErrorClassification(t *testing.T) {
	pool, err := pgxpool.New(t.Context(), "postgres://127.0.0.1:1/orders?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	t.Run("nil_inputs_and_invalid_runner", func(t *testing.T) {
		checkCalls := 0
		r := Runner{
			CheckAccess: func(context.Context, *pgxpool.Pool) error {
				checkCalls++
				return nil
			},
			Authorize: noopAuthorize,
			Register:  SingleQueue(1),
		}
		if err := (Runner{}).RunWithPublisher(t.Context(), pool, noopPublish); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("zero runner = %v, want jobs.ErrRegistry", err)
		}
		if err := r.RunWithPublisher(t.Context(), nil, noopPublish); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("nil pool = %v, want jobs.ErrRegistry", err)
		}
		if err := r.RunWithPublisher(t.Context(), pool, nil); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("nil publish = %v, want jobs.ErrRegistry", err)
		}
		if checkCalls != 0 {
			t.Fatalf("CheckAccess called %d times on nil inputs", checkCalls)
		}
	})

	t.Run("pre_canceled_and_pre_expired", func(t *testing.T) {
		checkCalls := 0
		r := Runner{
			CheckAccess: func(context.Context, *pgxpool.Pool) error {
				checkCalls++
				return nil
			},
			Authorize: noopAuthorize,
			Register:  SingleQueue(1),
		}
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if err := r.RunWithPublisher(canceled, pool, noopPublish); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled = %v, want context.Canceled", err)
		}
		expired, expire := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer expire()
		if err := r.RunWithPublisher(expired, pool, noopPublish); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("pre-expired = %v, want context.DeadlineExceeded", err)
		}
		if checkCalls != 0 {
			t.Fatalf("CheckAccess called %d times on canceled/expired context", checkCalls)
		}
	})

	t.Run("check_access_deadline_and_error_classification", func(t *testing.T) {
		var sawDeadline bool
		var remaining time.Duration
		r := Runner{
			CheckAccess: func(ctx context.Context, _ *pgxpool.Pool) error {
				d, ok := ctx.Deadline()
				sawDeadline = ok
				remaining = time.Until(d)
				return &pgconn.PgError{Code: pgerrcode.InsufficientPrivilege}
			},
			Authorize: noopAuthorize,
			Register: func(*Worker) *jobs.Registry {
				t.Fatal("Register entered after CheckAccess failure")
				return nil
			},
		}
		if err := r.RunWithPublisher(t.Context(), pool, noopPublish); !errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("42501 error = %v, want jobs.ErrAccess", err)
		}
		if !sawDeadline || remaining <= 0 || remaining > startupTimeout {
			t.Fatalf("unexpected startup deadline: ok=%v remaining=%v", sawDeadline, remaining)
		}

		cases := []struct {
			name          string
			accessErr     error
			wantErr       error
			forbidErr     error
			wantReason    string
			preserveCause error
		}{
			{
				name:       "explicit_jobs_err_access",
				accessErr:  jobs.ErrAccess,
				wantErr:    jobs.ErrAccess,
				wantReason: "job_access_check_failed",
			},
			{
				name:       "outbox_err_invalid",
				accessErr:  outbox.ErrInvalid,
				wantErr:    jobs.ErrRegistry,
				wantReason: "job_registry_invalid",
			},
			{
				name:          "postgres_target_preserved_as_startup_failure",
				accessErr:     postgres.ErrTarget,
				wantErr:       errStartup,
				forbidErr:     jobs.ErrAccess,
				wantReason:    "job_startup_failed",
				preserveCause: postgres.ErrTarget,
			},
			{
				name:       "missing_table_not_misclassified_as_access",
				accessErr:  &pgconn.PgError{Code: pgerrcode.UndefinedTable},
				wantErr:    errStartup,
				forbidErr:  jobs.ErrAccess,
				wantReason: "job_startup_failed",
			},
			{
				name:       "internal_deadline_while_parent_live_is_startup_failure",
				accessErr:  context.DeadlineExceeded,
				wantErr:    errStartup,
				forbidErr:  context.DeadlineExceeded,
				wantReason: "job_startup_failed",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				r := Runner{
					CheckAccess: func(context.Context, *pgxpool.Pool) error { return tc.accessErr },
					Authorize:   noopAuthorize,
					Register: func(*Worker) *jobs.Registry {
						t.Fatal("Register entered after CheckAccess error")
						return nil
					},
				}
				err := r.RunWithPublisher(t.Context(), pool, noopPublish)
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("%s returned %v, want %v", tc.name, err, tc.wantErr)
				}
				if tc.forbidErr != nil && errors.Is(err, tc.forbidErr) {
					t.Fatalf("%s unexpectedly matched %v: %v", tc.name, tc.forbidErr, err)
				}
				if tc.preserveCause != nil && !errors.Is(err, tc.preserveCause) {
					t.Fatalf("%s lost cause %v: %v", tc.name, tc.preserveCause, err)
				}
				if got := reason(err); got != tc.wantReason {
					t.Fatalf("%s reason = %q, want %q", tc.name, got, tc.wantReason)
				}
			})
		}
	})

	t.Run("parent_cancel_during_check_access", func(t *testing.T) {
		for _, returnErr := range []error{nil, jobs.ErrAccess, &pgconn.PgError{Code: pgerrcode.InsufficientPrivilege}} {
			parent, cancel := context.WithCancel(t.Context())
			r := Runner{
				CheckAccess: func(context.Context, *pgxpool.Pool) error {
					cancel()
					return returnErr
				},
				Authorize: noopAuthorize,
				Register: func(*Worker) *jobs.Registry {
					t.Fatal("Register entered after parent cancellation")
					return nil
				},
			}
			if err := r.RunWithPublisher(parent, pool, noopPublish); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancel with returnErr=%v got %v, want context.Canceled", returnErr, err)
			}
		}
	})

	t.Run("nil_registry_rejected", func(t *testing.T) {
		r := Runner{
			CheckAccess: noopCheckAccess,
			Authorize:   noopAuthorize,
			Register:    func(*Worker) *jobs.Registry { return nil },
		}
		if err := r.RunWithPublisher(t.Context(), pool, noopPublish); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("nil registry = %v, want jobs.ErrRegistry", err)
		}
	})

	t.Run("river_startup_failure_wrapped_as_err_startup_over_drain", func(t *testing.T) {
		r := Runner{
			CheckAccess: noopCheckAccess,
			Authorize:   noopAuthorize,
			Register:    SingleQueue(1),
		}
		err := r.RunWithPublisher(t.Context(), pool, noopPublish)
		if !errors.Is(err, errStartup) {
			t.Fatalf("RunWithPublisher against unreachable PG = %v, want errStartup", err)
		}
		if got := reason(errors.Join(err, broker.ErrDrain)); got != "job_startup_failed" {
			t.Fatalf("reason(joined river startup + drain) = %q, want job_startup_failed", got)
		}
	})
}

func TestRunConfigYAMLTelemetryOrderAndNoBrokerDialOnAccessFailure(t *testing.T) {
	t.Run("yaml_loading_and_strict_fields", func(t *testing.T) {
		addr, caPath, passPath := writeTestPGFixture(t)
		minimalPath := writeRelayYAML(t, "orders", addr, caPath, passPath, "")
		var minimal Config
		if err := local.LoadWithOptional(minimalPath, &minimal); err != nil {
			t.Fatalf("minimal YAML load: %v", err)
		}
		if minimal.Postgres.Database != "orders" || minimal.JetStream.InboxPrefix != "_INBOX.orders_pub" || minimal.Telemetry != nil {
			t.Fatalf("unexpected minimal config: %+v", minimal)
		}

		withTelPath := writeRelayYAML(t, "orders", addr, caPath, passPath, "Telemetry:\n  Enabled: false\n  Endpoint: otel.test:4318\n")
		var withTel Config
		if err := local.LoadWithOptional(withTelPath, &withTel); err != nil {
			t.Fatalf("telemetry YAML load: %v", err)
		}
		if withTel.Telemetry == nil || withTel.Telemetry.Endpoint != "otel.test:4318" {
			t.Fatalf("unexpected telemetry config: %+v", withTel.Telemetry)
		}

		unknownPath := writeRelayYAML(t, "orders", addr, caPath, passPath, "UnknownField: true\n")
		var rejected Config
		if err := local.LoadWithOptional(unknownPath, &rejected); err == nil {
			t.Fatal("unknown YAML field loaded")
		}
	})

	t.Run("pre_canceled_does_not_initialize_telemetry", func(t *testing.T) {
		isolateRelayTelemetry(t)
		before := otel.GetTracerProvider()
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if err := validRunner().Run(canceled, Config{}); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled Run (disabled telemetry) = %v, want context.Canceled", err)
		}
		if otel.GetTracerProvider() != before {
			t.Fatal("pre-canceled Run mutated global TracerProvider")
		}
		expired, expire := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer expire()
		if err := validRunner().Run(expired, Config{}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("pre-expired Run (disabled telemetry) = %v, want context.DeadlineExceeded", err)
		}
		if otel.GetTracerProvider() != before {
			t.Fatal("pre-expired Run mutated global TracerProvider")
		}
		badTel := Config{Telemetry: &telemetry.Config{Enabled: true, Endpoint: "bad"}}
		if err := validRunner().Run(canceled, badTel); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled Run (bad telemetry) = %v, want context.Canceled", err)
		}
		if err := validRunner().Run(expired, badTel); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("pre-expired Run (bad telemetry) = %v, want context.DeadlineExceeded", err)
		}
	})

	t.Run("invalid_enabled_telemetry_rejected_before_postgres_or_access", func(t *testing.T) {
		isolateRelayTelemetry(t)
		addr, caPath, passPath := writeTestPGFixture(t)
		r := validRunner()
		r.CheckAccess = func(context.Context, *pgxpool.Pool) error {
			t.Fatal("CheckAccess entered despite invalid telemetry")
			return nil
		}
		cfg := Config{
			Postgres:  validPGConfig("orders", addr, caPath, passPath),
			Telemetry: &telemetry.Config{Enabled: true, Endpoint: "https://bad.test:4318", SampleRatio: 1},
		}
		if err := r.Run(t.Context(), cfg); !errors.Is(err, telemetry.ErrConfig) {
			t.Fatalf("invalid telemetry Run = %v, want telemetry.ErrConfig", err)
		}
	})

	t.Run("access_failure_skips_jetstream_unregisters_pool_metrics_and_flushes_telemetry", func(t *testing.T) {
		isolateRelayTelemetry(t)
		addr, caPath, passPath := writeTestPGFixture(t)

		jsLn, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer jsLn.Close()
		var brokerDials atomic.Int32
		go func() {
			for {
				conn, acceptErr := jsLn.Accept()
				if acceptErr != nil {
					return
				}
				brokerDials.Add(1)
				_ = conn.Close()
			}
		}()

		var poolRef atomic.Pointer[pgxpool.Pool]
		var sawTraces, sawMetrics atomic.Bool
		endpoint, collectorCA := startRelayCollector(t, func(w http.ResponseWriter, req *http.Request) {
			if pool := poolRef.Load(); pool == nil || !isClosedPool(pool) {
				t.Error("pool was still open during telemetry shutdown flush")
			}
			var reader io.Reader = req.Body
			if req.Header.Get("Content-Encoding") == "gzip" {
				gz, gzErr := gzip.NewReader(req.Body)
				if gzErr != nil {
					t.Error(gzErr)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				defer gz.Close()
				reader = gz
			}
			body, readErr := io.ReadAll(reader)
			if readErr != nil || len(body) == 0 {
				t.Errorf("missing shutdown payload for %s: %v", req.URL.Path, readErr)
			}
			if bytes.Contains(body, []byte("relay-secret-pass-canary")) {
				t.Errorf("%s payload leaked password canary", req.URL.Path)
			}
			if !bytes.Contains(body, []byte("orders-worker")) {
				t.Errorf("%s payload missing service.name orders-worker", req.URL.Path)
			}
			switch req.URL.Path {
			case "/v1/traces":
				sawTraces.Store(true)
			case "/v1/metrics":
				sawMetrics.Store(true)
			}
			w.WriteHeader(http.StatusOK)
		})

		r := validRunner()
		r.CheckAccess = func(ctx context.Context, pool *pgxpool.Pool) error {
			poolRef.Store(pool)
			_, span := otel.Tracer("relay.test").Start(ctx, "relay.access.probe")
			span.SetStatus(otelcodes.Error, jobs.ErrAccess.Error())
			span.End()
			return jobs.ErrAccess
		}
		cfg := Config{
			Postgres: validPGConfig("orders", addr, caPath, passPath),
			JetStream: broker.Config{
				URL:         "tls://" + jsLn.Addr().String(),
				CAFile:      caPath,
				CertFile:    caPath,
				KeyFile:     passPath,
				InboxPrefix: "_INBOX.orders_pub",
			},
			Telemetry: &telemetry.Config{
				Enabled:          true,
				Endpoint:         endpoint,
				CAFile:           collectorCA,
				SampleRatio:      1,
				ExportIntervalMs: 60000,
			},
		}
		if err := r.Run(t.Context(), cfg); !errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("access failure Run = %v, want jobs.ErrAccess", err)
		}
		if brokerDials.Load() != 0 {
			t.Fatalf("JetStream dialed %d times despite CheckAccess failure", brokerDials.Load())
		}
		if pool := poolRef.Load(); pool == nil || !isClosedPool(pool) {
			t.Fatal("pool was not closed after CheckAccess failure")
		}
		if !sawTraces.Load() || !sawMetrics.Load() {
			t.Fatalf("missing telemetry export on exit: traces=%t metrics=%t", sawTraces.Load(), sawMetrics.Load())
		}
	})

	t.Run("observe_pool_unregistered_while_pool_open_on_jetstream_config_error", func(t *testing.T) {
		isolateRelayTelemetry(t)
		addr, caPath, passPath := writeTestPGFixture(t)
		reader := sdkmetric.NewManualReader()
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

		var poolRef *pgxpool.Pool
		otel.SetMeterProvider(&spyMeterProvider{
			MeterProvider: mp,
			onUnregister: func() {
				if poolRef == nil || isClosedPool(poolRef) {
					t.Error("pool must remain open until observation stops")
				}
			},
		})

		var observedDuringCheck map[string]bool
		r := validRunner()
		r.CheckAccess = func(_ context.Context, pool *pgxpool.Pool) error {
			poolRef = pool
			observedDuringCheck = collectPoolMetricNames(t, reader)
			return nil
		}
		cfg := Config{
			Postgres:  validPGConfig("orders", addr, caPath, passPath),
			JetStream: broker.Config{URL: "http://not-tls:4222"},
		}
		if err := r.Run(t.Context(), cfg); !errors.Is(err, broker.ErrConfig) {
			t.Fatalf("bad jetstream config Run = %v, want jetstream.ErrConfig", err)
		}
		for _, wantMetric := range []string{"db_pool_connections", "db_pool_acquire_canceled_total", "db_pool_empty_wait_seconds_total"} {
			if !observedDuringCheck[wantMetric] {
				t.Fatalf("missing pool metric %s during startup (got %v)", wantMetric, observedDuringCheck)
			}
		}
		if poolRef == nil || !isClosedPool(poolRef) {
			t.Fatal("pool was not closed after jetstream config error")
		}
		if after := collectPoolMetricNames(t, reader); len(after) != 0 {
			t.Fatalf("pool metrics still emitted after Run exit: %v", after)
		}
	})

	t.Run("blackhole_collector_bounds_shutdown_and_redacts_logs", func(t *testing.T) {
		isolateRelayTelemetry(t)
		var logs syncLogBuffer
		logx.SetWriter(logx.NewWriter(&logs))

		addr, caPath, _ := writeTestPGFixture(t)
		endpoint, collectorCA := startBlackholeCollector(t)
		cfg := Config{
			Postgres: validPGConfig("orders", addr, caPath, filepath.Join(t.TempDir(), "missing-password")),
			Telemetry: &telemetry.Config{
				Enabled:          true,
				Endpoint:         endpoint,
				CAFile:           collectorCA,
				SampleRatio:      1,
				ExportIntervalMs: 100,
			},
		}
		start := time.Now()
		err := validRunner().Run(t.Context(), cfg)
		elapsed := time.Since(start)
		if !errors.Is(err, postgres.ErrConfig) {
			t.Fatalf("bad postgres with blackhole collector = %v, want postgres.ErrConfig", err)
		}
		if elapsed > 1500*time.Millisecond {
			t.Fatalf("telemetry shutdown was not bounded: %v", elapsed)
		}
		if strings.Contains(logs.String(), endpoint) || strings.Contains(logs.String(), "127.0.0.1") {
			t.Fatalf("logs leaked collector endpoint: %s", logs.String())
		}
	})
}

func TestExecuteFlagsRedactionAndReasonPrecedence(t *testing.T) {
	addr, caPath, passPath := writeTestPGFixture(t)
	const canaryMarker = "RELAY_CONFIG_CANARY"
	validPath := writeRelayYAML(t, "orders", addr, caPath, passPath, "")
	invalidYAML := writeRelayYAML(t, "orders", addr, caPath, passPath, canaryMarker+": leak\n")

	t.Run("invalid_spec_reports_registry_invalid", func(t *testing.T) {
		var stderr bytes.Buffer
		code := (Runner{}).execute(t.Context(), []string{"-f", validPath}, &stderr, validPath, func(context.Context, Config) error {
			t.Fatal("runFn entered on invalid spec")
			return nil
		})
		if code != 1 || stderr.String() != "relay failed job_registry_invalid\n" {
			t.Fatalf("invalid spec got code=%d stderr=%q", code, stderr.String())
		}
	})

	t.Run("flag_and_yaml_errors_redacted", func(t *testing.T) {
		cases := []struct {
			name       string
			args       []string
			defaultCfg string
		}{
			{"unknown_flag", []string{"--" + canaryMarker + "=1"}, validPath},
			{"duplicate_f", []string{"-f", validPath, "-f", canaryMarker}, validPath},
			{"blank_f", []string{"-f", "   "}, validPath},
			{"extra_positional", []string{"-f", validPath, canaryMarker}, validPath},
			{"blank_default_config", nil, "   "},
			{"missing_config_file", []string{"-f", filepath.Join(t.TempDir(), canaryMarker+".yaml")}, validPath},
			{"invalid_yaml_field", []string{"-f", invalidYAML}, validPath},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var stderr bytes.Buffer
				code := validRunner().execute(t.Context(), tc.args, &stderr, tc.defaultCfg, func(context.Context, Config) error {
					t.Fatal("runFn entered despite invalid flags/config")
					return nil
				})
				want := "orders worker failed worker_config_invalid\n"
				if code != 1 || stderr.String() != want {
					t.Fatalf("%s got code=%d stderr=%q, want %q", tc.name, code, stderr.String(), want)
				}
				for _, forbidden := range []string{canaryMarker, "flag provided", "Usage of"} {
					if strings.Contains(stderr.String(), forbidden) {
						t.Fatalf("%s leaked %q in stderr %q", tc.name, forbidden, stderr.String())
					}
				}
			})
		}
	})

	t.Run("pre_canceled_before_load_reports_startup_canceled", func(t *testing.T) {
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		var stderr bytes.Buffer
		code := validRunner().execute(canceled, []string{"-f", validPath}, &stderr, validPath, func(context.Context, Config) error {
			t.Fatal("runFn entered on pre-canceled context")
			return nil
		})
		if code != 1 || stderr.String() != "orders worker failed startup_canceled\n" {
			t.Fatalf("pre-canceled execute got code=%d stderr=%q", code, stderr.String())
		}
	})

	t.Run("reason_classification_and_precedence", func(t *testing.T) {
		cases := []struct {
			name       string
			runErr     error
			wantCode   int
			wantStderr string
		}{
			{"clean_exit", nil, 0, ""},
			{"drain_timeout", jobs.ErrDrainTimeout, 1, "orders worker failed job_drain_timeout\n"},
			{"registry_invalid", jobs.ErrRegistry, 1, "orders worker failed job_registry_invalid\n"},
			{"joined_registry_and_drain", errors.Join(jobs.ErrRegistry, broker.ErrDrain), 1, "orders worker failed job_registry_invalid\n"},
			{"jobs_config", jobs.ErrConfig, 1, "orders worker failed worker_config_invalid\n"},
			{"postgres_config", postgres.ErrConfig, 1, "orders worker failed worker_config_invalid\n"},
			{"jetstream_config", broker.ErrConfig, 1, "orders worker failed worker_config_invalid\n"},
			{"telemetry_config", telemetry.ErrConfig, 1, "orders worker failed worker_config_invalid\n"},
			{"access_failed", jobs.ErrAccess, 1, "orders worker failed job_access_check_failed\n"},
			{"joined_access_and_drain", errors.Join(jobs.ErrAccess, broker.ErrDrain), 1, "orders worker failed job_access_check_failed\n"},
			{"unknown_kind", jobs.ErrUnknownKind, 1, "orders worker failed job_kind_unregistered, restore a worker with compatible job decoders before retrying\n"},
			{"joined_unknown_kind_and_drain", errors.Join(jobs.ErrUnknownKind, broker.ErrDrain), 1, "orders worker failed job_kind_unregistered, restore a worker with compatible job decoders before retrying\n"},
			{"jetstream_unavailable", broker.ErrUnavailable, 1, "orders worker failed jetstream_unavailable\n"},
			{"joined_unavailable_and_drain", errors.Join(broker.ErrUnavailable, broker.ErrDrain), 1, "orders worker failed jetstream_unavailable\n"},
			{"startup_canceled", context.Canceled, 1, "orders worker failed startup_canceled\n"},
			{"joined_canceled_and_drain", errors.Join(context.Canceled, broker.ErrDrain), 1, "orders worker failed startup_canceled\n"},
			{"startup_timeout", context.DeadlineExceeded, 1, "orders worker failed startup_timeout\n"},
			{"startup_error", errStartup, 1, "orders worker failed job_startup_failed\n"},
			{"joined_startup_and_drain", errors.Join(errStartup, broker.ErrDrain), 1, "orders worker failed job_startup_failed\n"},
			{"jetstream_drain", broker.ErrDrain, 1, "orders worker failed jetstream_drain\n"},
			{"raw_secret_error_redacted", errors.New("raw sql " + canaryMarker), 1, "orders worker failed job_startup_failed\n"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var stderr bytes.Buffer
				code := validRunner().execute(t.Context(), []string{"-f", validPath}, &stderr, validPath, func(context.Context, Config) error {
					return tc.runErr
				})
				if code != tc.wantCode || stderr.String() != tc.wantStderr {
					t.Fatalf("%s got code=%d stderr=%q, want code=%d stderr=%q", tc.name, code, stderr.String(), tc.wantCode, tc.wantStderr)
				}
				if strings.Contains(stderr.String(), canaryMarker) {
					t.Fatalf("%s leaked secret in stderr: %q", tc.name, stderr.String())
				}
			})
		}
	})
}

func TestMainSubprocessBehavior(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	addr, caPath, passPath := writeTestPGFixture(t)
	validYAML := writeRelayYAML(t, "orders", addr, caPath, passPath, "")
	badYAML := writeRelayYAML(t, "orders", addr, caPath, passPath, "UnknownField: 1\n")
	const marker = "SECRET_RELAY_SUBPROC_CANARY"
	badTelYAML := writeRelayYAML(t, "orders", addr, caPath, passPath,
		"Telemetry:\n  Enabled: true\n  Endpoint: https://"+marker+".test:4318\n  SampleRatio: 1\n")

	baseEnv := cleanPGEnv(os.Environ())
	cases := []struct {
		name       string
		mode       string
		defaultCfg string
		flagCfg    string
		wantStderr string
	}{
		{
			name:       "invalid_spec",
			mode:       "invalid_spec",
			defaultCfg: validYAML,
			wantStderr: "relay failed job_registry_invalid\n",
		},
		{
			name:       "unknown_flag_redacted",
			mode:       "unknown_flag",
			defaultCfg: validYAML,
			wantStderr: "orders worker failed worker_config_invalid\n",
		},
		{
			name:       "extra_args_rejected",
			mode:       "extra_args",
			defaultCfg: validYAML,
			flagCfg:    validYAML,
			wantStderr: "orders worker failed worker_config_invalid\n",
		},
		{
			name:       "default_config_loaded",
			mode:       "default_config",
			defaultCfg: validYAML,
			wantStderr: "orders worker failed job_access_check_failed\n",
		},
		{
			name:       "flag_f_overrides_bad_default",
			mode:       "flag_f_config",
			defaultCfg: badYAML,
			flagCfg:    validYAML,
			wantStderr: "orders worker failed job_access_check_failed\n",
		},
		{
			name:       "invalid_telemetry_redacted",
			mode:       "flag_f_config",
			defaultCfg: validYAML,
			flagCfg:    badTelYAML,
			wantStderr: "orders worker failed worker_config_invalid\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), exe)
			cmd.Env = append(append([]string(nil), baseEnv...),
				"OUTBOX_RELAY_TEST_MAIN="+tc.mode,
				"OUTBOX_RELAY_TEST_DEFAULT_CONFIG="+tc.defaultCfg,
				"OUTBOX_RELAY_TEST_CONFIG="+tc.flagCfg,
				"OUTBOX_RELAY_TEST_MARKER="+marker,
			)
			var stdout, stderr bytes.Buffer
			cmd.Stdout = &stdout
			cmd.Stderr = &stderr
			runErr := cmd.Run()
			if runErr == nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 1 {
				t.Fatalf("%s got err=%v code=%v stderr=%q", tc.name, runErr, cmd.ProcessState, stderr.String())
			}
			if stderr.String() != tc.wantStderr {
				t.Fatalf("%s stderr = %q, want %q", tc.name, stderr.String(), tc.wantStderr)
			}
			if strings.Contains(stdout.String()+stderr.String(), marker) ||
				strings.Contains(stderr.String(), "flag provided") ||
				strings.Contains(stderr.String(), "Usage of") {
				t.Fatalf("%s leaked marker/flag output: stdout=%q stderr=%q", tc.name, stdout.String(), stderr.String())
			}
		})
	}
}
