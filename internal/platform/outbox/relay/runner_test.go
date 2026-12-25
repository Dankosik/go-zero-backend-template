package relay

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric/noop"

	"example.com/backend/internal/platform/event"
	broker "example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres"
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
	otel.SetMeterProvider(noop.NewMeterProvider())
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetMeterProvider(prevMP)
		otel.SetTextMapPropagator(prevProp)
	})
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

func TestRunnerValidationAndRoutesSnapshot(t *testing.T) {
	checkCalls, registerCalls := 0, 0
	countingCheck := func(context.Context, *pgxpool.Pool) error { checkCalls++; return nil }
	countingRegister := func(w *Worker) *jobs.Registry { registerCalls++; return SingleQueue(1)(w) }
	validRoutes := outbox.Routes{testBinding(): "ORDERS"}

	base := Runner{
		Owner:       "orders",
		ServiceName: "orders-worker",
		Routes:      validRoutes,
		Register:    countingRegister,
	}
	for name, mutate := range map[string]func(*Runner){
		"missing_owner":           func(r *Runner) { r.Owner = "" },
		"padded_owner":            func(r *Runner) { r.Owner = " orders " },
		"invalid_service_name":    func(r *Runner) { r.ServiceName = "Bad Name" },
		"missing_register":        func(r *Runner) { r.Register = nil },
		"single_queue_zero":       func(r *Runner) { r.Register = SingleQueue(0) },
		"neither_routes_nor_auth": func(r *Runner) { r.Routes = nil },
		"both_routes_and_check":   func(r *Runner) { r.CheckAccess = countingCheck },
		"both_routes_and_auth":    func(r *Runner) { r.Authorize = noopAuthorize },
		"empty_routes":            func(r *Runner) { r.Routes = outbox.Routes{} },
		"invalid_route_binding":   func(r *Runner) { r.Routes = outbox.Routes{{}: "ORDERS"} },
		"invalid_route_dest":      func(r *Runner) { r.Routes = outbox.Routes{testBinding(): "ORDERS.BAD"} },
		"missing_check_access":    func(r *Runner) { r.Routes = nil; r.Authorize = noopAuthorize },
		"missing_authorize":       func(r *Runner) { r.Routes = nil; r.CheckAccess = countingCheck },
	} {
		t.Run("process/"+name, func(t *testing.T) {
			r := base
			mutate(&r)
			if err := r.Run(t.Context(), Config{}); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("Run(%s) = %v, want jobs.ErrRegistry", name, err)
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
		r := Runner{Owner: "orders", ServiceName: "orders-worker", Routes: routes, Register: SingleQueue(1)}
		worker, err := r.resolveProcess()
		if err != nil || worker.CheckAccess == nil || worker.Authorize == nil {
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
		if err := worker.Authorize(t.Context(), pool, 1, tamperedPub); !errors.Is(err, outbox.ErrInvalid) {
			t.Fatalf("mutated caller route map accepted TAMPERED destination: %v", err)
		}
		origPub, err := outbox.New("ORDERS", msg)
		if err != nil {
			t.Fatal(err)
		}
		origCtx, origCancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer origCancel()
		if err := worker.Authorize(origCtx, pool, 1, origPub); err == nil || errors.Is(err, outbox.ErrInvalid) {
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

	t.Run("nil_inputs_and_pre_done_context", func(t *testing.T) {
		checkCalls := 0
		r := Runner{
			CheckAccess: func(context.Context, *pgxpool.Pool) error { checkCalls++; return nil },
			Authorize:   noopAuthorize,
			Register:    SingleQueue(1),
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
			t.Fatalf("CheckAccess called %d times on rejected inputs", checkCalls)
		}
	})

	t.Run("check_access_deadline_and_error_classification", func(t *testing.T) {
		denied := &pgconn.PgError{Code: pgerrcode.InsufficientPrivilege}
		var sawDeadline bool
		var remaining time.Duration
		failRegister := func(*Worker) *jobs.Registry {
			t.Fatal("Register entered after CheckAccess failure")
			return nil
		}
		r := Runner{
			CheckAccess: func(ctx context.Context, _ *pgxpool.Pool) error {
				d, ok := ctx.Deadline()
				sawDeadline, remaining = ok, time.Until(d)
				return denied
			},
			Authorize: noopAuthorize,
			Register:  failRegister,
		}
		if err := r.RunWithPublisher(t.Context(), pool, noopPublish); !errors.Is(err, jobs.ErrAccess) || !errors.Is(err, denied) {
			t.Fatalf("42501 error = %v, want jobs.ErrAccess and original SQL error", err)
		}
		if !sawDeadline || remaining <= 0 || remaining > startupTimeout {
			t.Fatalf("unexpected startup deadline: ok=%v remaining=%v", sawDeadline, remaining)
		}

		for _, tc := range []struct {
			name          string
			accessErr     error
			wantErr       error
			forbidErr     error
			wantReason    string
			preserveCause error
		}{
			{"explicit_jobs_err_access", jobs.ErrAccess, jobs.ErrAccess, nil, "job_access_check_failed", nil},
			{"outbox_err_invalid", outbox.ErrInvalid, jobs.ErrRegistry, nil, "job_registry_invalid", nil},
			{"postgres_target_as_startup", postgres.ErrTarget, errStartup, jobs.ErrAccess, "job_startup_failed", postgres.ErrTarget},
			{"missing_table_not_access", &pgconn.PgError{Code: pgerrcode.UndefinedTable}, errStartup, jobs.ErrAccess, "job_startup_failed", nil},
			{"internal_deadline_as_startup", context.DeadlineExceeded, errStartup, context.DeadlineExceeded, "job_startup_failed", nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := Runner{
					CheckAccess: func(context.Context, *pgxpool.Pool) error { return tc.accessErr },
					Authorize:   noopAuthorize,
					Register:    failRegister,
				}
				err := r.RunWithPublisher(t.Context(), pool, noopPublish)
				if !errors.Is(err, tc.wantErr) || (tc.forbidErr != nil && errors.Is(err, tc.forbidErr)) ||
					(tc.preserveCause != nil && !errors.Is(err, tc.preserveCause)) || reason(err) != tc.wantReason {
					t.Fatalf("%s got err=%v reason=%q, want err=%v reason=%q", tc.name, err, reason(err), tc.wantErr, tc.wantReason)
				}
			})
		}
	})

	t.Run("parent_cancel_during_check_access", func(t *testing.T) {
		for _, returnErr := range []error{nil, jobs.ErrAccess, &pgconn.PgError{Code: pgerrcode.InsufficientPrivilege}} {
			parent, cancel := context.WithCancel(t.Context())
			r := Runner{
				CheckAccess: func(context.Context, *pgxpool.Pool) error { cancel(); return returnErr },
				Authorize:   noopAuthorize,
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

	t.Run("river_access_query_failure_wrapped_as_err_startup_over_drain", func(t *testing.T) {
		r := Runner{CheckAccess: noopCheckAccess, Authorize: noopAuthorize, Register: SingleQueue(1)}
		err := r.RunWithPublisher(t.Context(), pool, noopPublish)
		if !errors.Is(err, errStartup) {
			t.Fatalf("RunWithPublisher against unreachable PG = %v, want errStartup", err)
		}
		if got := reason(errors.Join(err, broker.ErrDrain)); got != "job_startup_failed" {
			t.Fatalf("reason(joined river startup + drain) = %q, want job_startup_failed", got)
		}
	})
}

func TestRunStartupOrderAndShutdownCleanup(t *testing.T) {
	t.Run("pre_done_does_not_initialize_telemetry", func(t *testing.T) {
		isolateRelayTelemetry(t)
		before := otel.GetTracerProvider()
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		badTel := Config{Telemetry: &telemetry.Config{Enabled: true, Endpoint: "bad"}}
		if err := validRunner().Run(canceled, badTel); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled Run = %v, want context.Canceled", err)
		}
		expired, expire := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer expire()
		if err := validRunner().Run(expired, Config{}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("pre-expired Run = %v, want context.DeadlineExceeded", err)
		}
		if otel.GetTracerProvider() != before {
			t.Fatal("pre-done Run mutated global TracerProvider")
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

	t.Run("access_failure_skips_jetstream_and_closes_pool", func(t *testing.T) {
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
		r := validRunner()
		r.CheckAccess = func(_ context.Context, pool *pgxpool.Pool) error {
			poolRef.Store(pool)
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
	})
}

func TestExecuteFlagsRedactionAndReasonPrecedence(t *testing.T) {
	addr, caPath, passPath := writeTestPGFixture(t)
	const canaryMarker = "RELAY_CONFIG_CANARY"
	validPath := writeRelayYAML(t, "orders", addr, caPath, passPath, "")
	invalidYAML := writeRelayYAML(t, "orders", addr, caPath, passPath, canaryMarker+": leak\n")

	t.Run("invalid_spec_reports_registry_invalid", func(t *testing.T) {
		var stderr bytes.Buffer
		code := (Runner{}).execute(t.Context(), []string{"-f", validPath}, &stderr, validPath)
		if code != 1 || stderr.String() != "relay failed job_registry_invalid\n" {
			t.Fatalf("invalid spec got code=%d stderr=%q", code, stderr.String())
		}
	})

	t.Run("flag_f_overrides_default_config", func(t *testing.T) {
		isolateRelayTelemetry(t)
		r := validRunner()
		r.CheckAccess = func(context.Context, *pgxpool.Pool) error { return jobs.ErrAccess }
		var stderr bytes.Buffer
		code := r.execute(t.Context(), []string{"-f", validPath}, &stderr, invalidYAML)
		if code != 1 || stderr.String() != "orders worker failed job_access_check_failed\n" {
			t.Fatalf("flag -f override got code=%d stderr=%q", code, stderr.String())
		}
	})

	t.Run("flag_and_yaml_errors_redacted", func(t *testing.T) {
		for _, tc := range []struct {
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
		} {
			t.Run(tc.name, func(t *testing.T) {
				var stderr bytes.Buffer
				code := validRunner().execute(t.Context(), tc.args, &stderr, tc.defaultCfg)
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
		code := validRunner().execute(canceled, []string{"-f", "missing.yaml"}, &stderr, validPath)
		if code != 1 || stderr.String() != "orders worker failed startup_canceled\n" {
			t.Fatalf("pre-canceled execute got code=%d stderr=%q", code, stderr.String())
		}
	})

	t.Run("reason_classification_and_precedence", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			runErr     error
			wantCode   int
			wantStderr string
		}{
			{"clean_exit", nil, 0, ""},
			{"drain_timeout", jobs.ErrDrainTimeout, 1, "orders worker failed job_drain_timeout\n"},
			{"registry_over_drain", errors.Join(jobs.ErrRegistry, broker.ErrDrain), 1, "orders worker failed job_registry_invalid\n"},
			{"jobs_config", jobs.ErrConfig, 1, "orders worker failed worker_config_invalid\n"},
			{"postgres_config", postgres.ErrConfig, 1, "orders worker failed worker_config_invalid\n"},
			{"jetstream_config", broker.ErrConfig, 1, "orders worker failed worker_config_invalid\n"},
			{"telemetry_config", telemetry.ErrConfig, 1, "orders worker failed worker_config_invalid\n"},
			{"access_over_drain", errors.Join(jobs.ErrAccess, broker.ErrDrain), 1, "orders worker failed job_access_check_failed\n"},
			{"unknown_kind_over_drain", errors.Join(jobs.ErrUnknownKind, broker.ErrDrain), 1, "orders worker failed job_kind_unregistered, restore a worker with compatible job decoders before retrying\n"},
			{"unavailable_over_drain", errors.Join(broker.ErrUnavailable, broker.ErrDrain), 1, "orders worker failed jetstream_unavailable\n"},
			{"canceled_over_drain", errors.Join(context.Canceled, broker.ErrDrain), 1, "orders worker failed startup_canceled\n"},
			{"startup_timeout", context.DeadlineExceeded, 1, "orders worker failed startup_timeout\n"},
			{"startup_over_drain", errors.Join(errStartup, broker.ErrDrain), 1, "orders worker failed job_startup_failed\n"},
			{"jetstream_drain", broker.ErrDrain, 1, "orders worker failed jetstream_drain\n"},
			{"raw_secret_error_redacted", errors.New("raw sql " + canaryMarker), 1, "orders worker failed job_startup_failed\n"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var stderr bytes.Buffer
				code := validRunner().report(&stderr, tc.runErr)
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
