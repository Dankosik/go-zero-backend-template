package runner

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"

	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

func noopCheckAccess(context.Context, *pgxpool.Pool) error { return nil }

func noopApply(string) (inbox.Apply, error) {
	return func(context.Context, pgx.Tx, inbox.Delivery) error { return nil }, nil
}

func validSpec() Subscriber {
	return Subscriber{
		Owner:       "orders",
		ServiceName: "orders-subscriber",
		Stream:      "ORDERS",
		Subject:     "orders.created.v1",
		CheckAccess: noopCheckAccess,
		Apply:       noopApply,
	}
}

func validYAMLFile(t *testing.T) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "subscriber.yaml")
	content := `Postgres:
  Address: postgres.test:5432
  Database: orders
  User: orders_worker
  PasswordFile: /config/password
  CAFile: /config/ca.crt
  MaxConns: 2
JetStream:
  URL: tls://broker.test:4222
  CAFile: /config/broker_ca.crt
  CertFile: /config/sub.crt
  KeyFile: /config/sub.key
  InboxPrefix: _INBOX.orders_sub
LogicalConsumer: orders.created
Durable: ORDERS_CREATED
Generation: g1
`
	if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

func TestSubscriberValidation(t *testing.T) {
	applyCalls := 0
	countingApply := func(string) (inbox.Apply, error) {
		applyCalls++
		return func(context.Context, pgx.Tx, inbox.Delivery) error { return nil }, nil
	}
	validCfg := Config{LogicalConsumer: "orders.created", Durable: "ORDERS_CREATED", Generation: "g1"}

	for name, mutate := range map[string]func(*Subscriber){
		"missing_owner":        func(s *Subscriber) { s.Owner = "" },
		"padded_owner":         func(s *Subscriber) { s.Owner = " orders " },
		"invalid_service_name": func(s *Subscriber) { s.ServiceName = "Bad Name" },
		"missing_stream":       func(s *Subscriber) { s.Stream = "" },
		"padded_stream":        func(s *Subscriber) { s.Stream = " ORDERS " },
		"missing_subject":      func(s *Subscriber) { s.Subject = "" },
		"padded_subject":       func(s *Subscriber) { s.Subject = " orders.created.v1 " },
		"missing_check_access": func(s *Subscriber) { s.CheckAccess = nil },
		"missing_apply":        func(s *Subscriber) { s.Apply = nil },
	} {
		t.Run("spec/"+name, func(t *testing.T) {
			spec := validSpec()
			spec.Apply = countingApply
			mutate(&spec)
			if err := spec.Run(t.Context(), validCfg); !errors.Is(err, ErrConfig) {
				t.Fatalf("Run(%s) = %v, want ErrConfig", name, err)
			}
		})
	}

	spec := validSpec()
	spec.Apply = countingApply
	for name, mutate := range map[string]func(*Config){
		"empty_logical_consumer": func(c *Config) { c.LogicalConsumer = "" },
		"padded_durable":         func(c *Config) { c.Durable = " ORDERS_CREATED " },
		"empty_generation":       func(c *Config) { c.Generation = "" },
	} {
		t.Run("config/"+name, func(t *testing.T) {
			cfg := validCfg
			mutate(&cfg)
			if err := spec.Run(t.Context(), cfg); !errors.Is(err, ErrConfig) {
				t.Fatalf("Run(%s) = %v, want ErrConfig", name, err)
			}
		})
	}
	if applyCalls != 0 {
		t.Fatalf("Apply called %d times on invalid specs/configs", applyCalls)
	}

	nilApplySpec := validSpec()
	nilApplySpec.Apply = func(string) (inbox.Apply, error) { return nil, nil }
	if err := nilApplySpec.Run(t.Context(), validCfg); !errors.Is(err, ErrConfig) {
		t.Fatalf("nil apply return = %v, want ErrConfig", err)
	}

	var gotConsumer string
	errApplySpec := validSpec()
	errApplySpec.Apply = func(logical string) (inbox.Apply, error) {
		gotConsumer = logical
		return nil, ErrAccess
	}
	if err := errApplySpec.Run(t.Context(), validCfg); !errors.Is(err, ErrAccess) || gotConsumer != validCfg.LogicalConsumer {
		t.Fatalf("apply error got err=%v consumer=%q", err, gotConsumer)
	}
}

func TestRunPreservesStartupCancellationAndDependencyErrors(t *testing.T) {
	spec := validSpec()
	cfg := Config{LogicalConsumer: "orders.created", Durable: "ORDERS_CREATED", Generation: "g1"}
	badTel := cfg
	badTel.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "not-a-target"}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	beforeProvider := otel.GetTracerProvider()
	if err := spec.Run(canceled, cfg); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Run before telemetry (disabled) = %v, want context.Canceled", err)
	}
	if otel.GetTracerProvider() != beforeProvider {
		t.Fatal("canceled Run initialized telemetry provider")
	}
	if err := spec.Run(canceled, badTel); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Run before telemetry = %v, want context.Canceled", err)
	}

	expired, expire := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer expire()
	if err := spec.Run(expired, badTel); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired Run before telemetry = %v, want context.DeadlineExceeded", err)
	}

	if err := spec.Run(t.Context(), badTel); !errors.Is(err, telemetry.ErrConfig) {
		t.Fatalf("bad telemetry Run = %v, want telemetry.ErrConfig", err)
	}
	if err := spec.Run(t.Context(), cfg); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("missing postgres config Run = %v, want postgres.ErrConfig", err)
	}
}

func TestExecuteReleasesStopAndClassifiesReasons(t *testing.T) {
	spec := validSpec()
	cfgPath := validYAMLFile(t)

	runExec := func(
		t *testing.T,
		s Subscriber,
		done <-chan struct{},
		defaultCfg string,
		args []string,
		runFn func(context.Context, context.CancelFunc, Config) error,
	) (code int, stopped, wrapped bool, stderr string) {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		var buf bytes.Buffer
		code = s.execute(
			ctx,
			func() { stopped = true; cancel() },
			done,
			func() { wrapped = true },
			defaultCfg,
			args,
			func(runCtx context.Context, cfg Config) error { return runFn(runCtx, cancel, cfg) },
			&buf,
		)
		return code, stopped, wrapped, buf.String()
	}

	for _, tc := range []struct {
		name     string
		spec     Subscriber
		file     string
		wantLine string
	}{
		{"invalid_spec", Subscriber{}, cfgPath, "subscriber failed " + ErrConfig.Error() + "\n"},
		{"missing_config", spec, filepath.Join(t.TempDir(), "missing.yaml"), "orders subscriber failed " + ErrConfig.Error() + "\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, stopped, wrapped, stderr := runExec(t, tc.spec, nil, tc.file, nil, func(context.Context, context.CancelFunc, Config) error {
				t.Fatal("runFn must not run")
				return nil
			})
			if code != 1 || !stopped || wrapped || stderr != tc.wantLine {
				t.Fatalf("%s got code=%d stopped=%v wrapped=%v stderr=%q want=%q", tc.name, code, stopped, wrapped, stderr, tc.wantLine)
			}
		})
	}

	t.Run("invalid_flags_and_extra_args_redacted", func(t *testing.T) {
		const secretMarker = "SECRET_SUBSCRIBER_FLAG_CANARY"
		for _, tc := range []struct {
			name       string
			defaultCfg string
			args       []string
		}{
			{"unknown_flag", cfgPath, []string{"--" + secretMarker + "=leak"}},
			{"help_flag", cfgPath, []string{"-h"}},
			{"duplicate_f", cfgPath, []string{"-f", cfgPath, "-f", secretMarker}},
			{"blank_f", cfgPath, []string{"-f", "   "}},
			{"trailing_arg", cfgPath, []string{"-f", cfgPath, secretMarker}},
			{"blank_default", "   ", nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				code, stopped, wrapped, stderr := runExec(t, spec, nil, tc.defaultCfg, tc.args, func(context.Context, context.CancelFunc, Config) error {
					t.Fatal("runFn must not run on invalid flags")
					return nil
				})
				want := "orders subscriber failed " + ErrConfig.Error() + "\n"
				if code != 1 || !stopped || wrapped || stderr != want {
					t.Fatalf("%s got code=%d stopped=%v wrapped=%v stderr=%q want=%q", tc.name, code, stopped, wrapped, stderr, want)
				}
				for _, forbidden := range []string{secretMarker, "flag provided", "Usage of"} {
					if strings.Contains(stderr, forbidden) {
						t.Fatalf("%s stderr leaked %q: %q", tc.name, forbidden, stderr)
					}
				}
			})
		}
	})

	t.Run("flag_f_overrides_invalid_default_config", func(t *testing.T) {
		var loaded Config
		code, stopped, wrapped, stderr := runExec(t, spec, nil, filepath.Join(t.TempDir(), "missing.yaml"), []string{"-f", cfgPath}, func(_ context.Context, _ context.CancelFunc, cfg Config) error {
			loaded = cfg
			return nil
		})
		if code != 0 || !stopped || wrapped || stderr != "" || loaded.LogicalConsumer != "orders.created" {
			t.Fatalf("flag -f override got code=%d stopped=%v wrapped=%v stderr=%q loaded=%+v", code, stopped, wrapped, stderr, loaded)
		}
	})

	for _, tc := range []struct {
		name       string
		runErr     error
		wantReason string
	}{
		{"config_error", ErrConfig, ErrConfig.Error()},
		{"postgres_config", postgres.ErrConfig, ErrConfig.Error()},
		{"jetstream_config", jetstream.ErrConfig, ErrConfig.Error()},
		{"telemetry_config", telemetry.ErrConfig, ErrConfig.Error()},
		{"access_error", ErrAccess, ErrAccess.Error()},
		{"jetstream_consumer", errors.Join(jetstream.ErrConsumer, jetstream.ErrDrain), jetstream.ErrConsumer.Error()},
		{"jetstream_unavailable", errors.Join(jetstream.ErrUnavailable, jetstream.ErrDrain), jetstream.ErrUnavailable.Error()},
		{"startup_canceled", errors.Join(context.Canceled, jetstream.ErrDrain), "startup_canceled"},
		{"startup_timeout", context.DeadlineExceeded, "startup_timeout"},
		{"jetstream_drain", jetstream.ErrDrain, jetstream.ErrDrain.Error()},
		{"unexpected_error_redacted", errors.New("raw sql secret"), "orders_subscriber_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, stopped, wrapped, stderr := runExec(t, spec, nil, cfgPath, nil, func(context.Context, context.CancelFunc, Config) error {
				return tc.runErr
			})
			wantLine := "orders subscriber failed " + tc.wantReason + "\n"
			if code != 1 || !stopped || wrapped || stderr != wantLine {
				t.Fatalf("%s got code=%d stopped=%v wrapped=%v stderr=%q want=%q", tc.name, code, stopped, wrapped, stderr, wantLine)
			}
		})
	}

	t.Run("startup_cancellation_distinct_from_clean_drain", func(t *testing.T) {
		code, stopped, wrapped, stderr := runExec(t, spec, nil, cfgPath, nil, func(_ context.Context, cancel context.CancelFunc, _ Config) error {
			cancel()
			return context.Canceled
		})
		want := "orders subscriber failed startup_canceled\n"
		if code != 1 || !stopped || !wrapped || stderr != want {
			t.Fatalf("startup cancel got code=%d stopped=%v wrapped=%v stderr=%q want=%q", code, stopped, wrapped, stderr, want)
		}
	})

	t.Run("clean_stop_during_processing_exits_zero_after_wrapup", func(t *testing.T) {
		var loaded Config
		code, stopped, wrapped, stderr := runExec(t, spec, nil, cfgPath, nil, func(_ context.Context, cancel context.CancelFunc, cfg Config) error {
			loaded = cfg
			cancel()
			return nil
		})
		if code != 0 || !stopped || !wrapped || stderr != "" {
			t.Fatalf("clean stop got code=%d stopped=%v wrapped=%v stderr=%q", code, stopped, wrapped, stderr)
		}
		if loaded.LogicalConsumer != "orders.created" || loaded.Durable != "ORDERS_CREATED" || loaded.Generation != "g1" || loaded.Telemetry != nil {
			t.Fatalf("unexpected loaded config: %+v", loaded)
		}
	})

	t.Run("already_done_exits_cleanly_and_stops", func(t *testing.T) {
		done := make(chan struct{})
		close(done)
		code, stopped, wrapped, stderr := runExec(t, spec, done, cfgPath, nil, func(context.Context, context.CancelFunc, Config) error {
			t.Fatal("runFn must not run when proc already done")
			return nil
		})
		if code != 0 || !stopped || wrapped || stderr != "" {
			t.Fatalf("already done got code=%d stopped=%v wrapped=%v stderr=%q", code, stopped, wrapped, stderr)
		}
	})
}

func stalledPGConfig(t *testing.T) Config {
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
		SerialNumber:          big.NewInt(1),
		IsCA:                  true,
		BasicConstraintsValid: true,
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.pem")
	passPath := filepath.Join(dir, "password")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(passPath, []byte("secret-pass\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stopAccept := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			wg.Go(func() {
				<-stopAccept
				_ = conn.Close()
			})
		}
	})
	t.Cleanup(func() {
		close(stopAccept)
		_ = ln.Close()
		wg.Wait()
	})
	return Config{
		Postgres: postgres.Config{
			Address:      ln.Addr().String(),
			Database:     "orders",
			User:         "orders_worker",
			PasswordFile: passPath,
			CAFile:       caPath,
			MaxConns:     1,
		},
		LogicalConsumer: "orders.created",
		Durable:         "ORDERS_CREATED",
		Generation:      "g1",
	}
}

func TestRunDistinguishesInternalStartupTimeoutFromParentDeadline(t *testing.T) {
	spec := validSpec()
	cfg := stalledPGConfig(t)

	origTimeout := startupTimeout
	t.Cleanup(func() { startupTimeout = origTimeout })

	t.Run("internal_startup_timeout_not_classified_as_startup_timeout", func(t *testing.T) {
		startupTimeout = 50 * time.Millisecond
		err := spec.Run(t.Context(), cfg)
		if err == nil {
			t.Fatal("Run unexpectedly succeeded against stalled postgres")
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			t.Fatalf("internal startup timeout leaked context error: %v", err)
		}
		if got := spec.reason(err); got != "orders_subscriber_failed" {
			t.Fatalf("reason(internal startup timeout) = %q, want orders_subscriber_failed", got)
		}
		if got := spec.reason(errors.Join(err, jetstream.ErrDrain)); got != "orders_subscriber_failed" {
			t.Fatalf("reason(internal startup timeout + drain) = %q, want orders_subscriber_failed", got)
		}
	})

	t.Run("parent_deadline_classified_as_startup_timeout", func(t *testing.T) {
		startupTimeout = 2 * time.Second
		parent, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		err := spec.Run(parent, cfg)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("parent deadline Run = %v, want context.DeadlineExceeded", err)
		}
		if got := spec.reason(err); got != "startup_timeout" {
			t.Fatalf("reason(parent deadline) = %q, want startup_timeout", got)
		}
	})
}
