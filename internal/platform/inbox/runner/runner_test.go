package runner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/worker"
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
	oteltest.IsolateGlobals(t)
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
		env execEnv,
		runFn func(context.Context, context.CancelFunc, Config) error,
	) (code int, wrapped bool, stderr string) {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var buf bytes.Buffer
		env.waitStopNotice = func() { wrapped = true }
		env.run = func(runCtx context.Context, cfg Config) error { return runFn(runCtx, cancel, cfg) }
		env.stderr = &buf
		code = s.execute(ctx, env)
		return code, wrapped, buf.String()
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
			code, wrapped, stderr := runExec(t, tc.spec, execEnv{defaultConfig: tc.file}, func(context.Context, context.CancelFunc, Config) error {
				t.Fatal("runFn must not run")
				return nil
			})
			if code != 1 || wrapped || stderr != tc.wantLine {
				t.Fatalf("%s got code=%d wrapped=%v stderr=%q want=%q", tc.name, code, wrapped, stderr, tc.wantLine)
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
				code, wrapped, stderr := runExec(t, spec, execEnv{defaultConfig: tc.defaultCfg, args: tc.args}, func(context.Context, context.CancelFunc, Config) error {
					t.Fatal("runFn must not run on invalid flags")
					return nil
				})
				want := "orders subscriber failed " + ErrConfig.Error() + "\n"
				if code != 1 || wrapped || stderr != want {
					t.Fatalf("%s got code=%d wrapped=%v stderr=%q want=%q", tc.name, code, wrapped, stderr, want)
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
		env := execEnv{defaultConfig: filepath.Join(t.TempDir(), "missing.yaml"), args: []string{"-f", cfgPath}}
		code, wrapped, stderr := runExec(t, spec, env, func(_ context.Context, _ context.CancelFunc, cfg Config) error {
			loaded = cfg
			return nil
		})
		if code != 0 || wrapped || stderr != "" || loaded.LogicalConsumer != "orders.created" {
			t.Fatalf("flag -f override got code=%d wrapped=%v stderr=%q loaded=%+v", code, wrapped, stderr, loaded)
		}
	})

	for _, tc := range []struct {
		name       string
		runErr     error
		wantReason string
	}{
		{"config_error", ErrConfig, ErrConfig.Error()},
		{"worker_config", worker.ErrConfig, ErrConfig.Error()},
		{"jetstream_config", jetstream.ErrConfig, ErrConfig.Error()},
		{"access_error", ErrAccess, ErrAccess.Error()},
		{"jetstream_consumer", errors.Join(jetstream.ErrConsumer, jetstream.ErrDrain), jetstream.ErrConsumer.Error()},
		{"jetstream_unavailable", errors.Join(jetstream.ErrUnavailable, jetstream.ErrDrain), jetstream.ErrUnavailable.Error()},
		{"startup_canceled", errors.Join(context.Canceled, jetstream.ErrDrain), "startup_canceled"},
		{"startup_timeout", context.DeadlineExceeded, "startup_timeout"},
		{"jetstream_drain", jetstream.ErrDrain, jetstream.ErrDrain.Error()},
		{"pull_failed", fmt.Errorf("broker tls://user:canary@broker.test: %w", inbox.ErrPull), "inbox_pull_failed"},
		{"fetch_failed", errors.Join(errors.New("broker tls://user:canary@broker.test"), inbox.ErrFetch), "inbox_fetch_failed"},
		{"metadata_mismatch", inbox.ErrMetadataMismatch, "inbox_metadata_mismatch"},
		{"config_over_pull", errors.Join(inbox.ErrPull, ErrConfig), ErrConfig.Error()},
		{"startup_over_fetch", errors.Join(inbox.ErrFetch, errStartup, jetstream.ErrDrain), "orders_subscriber_failed"},
		{"drain_over_metadata", errors.Join(inbox.ErrMetadataMismatch, jetstream.ErrDrain), jetstream.ErrDrain.Error()},
		{"unrecognized_error_with_pull_text", errors.New("inbox pull failed"), "orders_subscriber_failed"},
		{"unexpected_error_redacted", errors.New("raw sql secret"), "orders_subscriber_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, wrapped, stderr := runExec(t, spec, execEnv{defaultConfig: cfgPath}, func(context.Context, context.CancelFunc, Config) error {
				return tc.runErr
			})
			wantLine := "orders subscriber failed " + tc.wantReason + "\n"
			if code != 1 || wrapped || stderr != wantLine {
				t.Fatalf("%s got code=%d wrapped=%v stderr=%q want=%q", tc.name, code, wrapped, stderr, wantLine)
			}
		})
	}

	t.Run("startup_cancellation_distinct_from_clean_drain", func(t *testing.T) {
		code, wrapped, stderr := runExec(t, spec, execEnv{defaultConfig: cfgPath}, func(_ context.Context, cancel context.CancelFunc, _ Config) error {
			cancel()
			return context.Canceled
		})
		want := "orders subscriber failed startup_canceled\n"
		if code != 1 || !wrapped || stderr != want {
			t.Fatalf("startup cancel got code=%d wrapped=%v stderr=%q want=%q", code, wrapped, stderr, want)
		}
	})

	t.Run("clean_stop_during_processing_exits_zero_after_wrapup", func(t *testing.T) {
		var loaded Config
		code, wrapped, stderr := runExec(t, spec, execEnv{defaultConfig: cfgPath}, func(_ context.Context, cancel context.CancelFunc, cfg Config) error {
			loaded = cfg
			cancel()
			return nil
		})
		if code != 0 || !wrapped || stderr != "" {
			t.Fatalf("clean stop got code=%d wrapped=%v stderr=%q", code, wrapped, stderr)
		}
		if loaded.LogicalConsumer != "orders.created" || loaded.Durable != "ORDERS_CREATED" || loaded.Generation != "g1" || loaded.Telemetry != nil {
			t.Fatalf("unexpected loaded config: %+v", loaded)
		}
	})

	t.Run("checks_wiring_and_flags_then_context_before_loading", func(t *testing.T) {
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		expired, expire := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer expire()
		missingConfig := filepath.Join(t.TempDir(), "missing.yaml")
		for _, tc := range []struct {
			name     string
			ctx      context.Context
			spec     Subscriber
			args     []string
			wantLine string
		}{
			{"missing_wiring", canceled, Subscriber{}, nil, "subscriber failed inbox_config_invalid\n"},
			{"invalid_flags", canceled, spec, []string{"-f"}, "orders subscriber failed inbox_config_invalid\n"},
			{"canceled", canceled, spec, nil, "orders subscriber failed startup_canceled\n"},
			{"expired", expired, spec, nil, "orders subscriber failed startup_timeout\n"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var buf bytes.Buffer
				code := tc.spec.execute(tc.ctx, execEnv{
					defaultConfig: missingConfig,
					args:          tc.args,
					run: func(context.Context, Config) error {
						t.Fatal("runFn must not run when context is already done")
						return nil
					},
					stderr: &buf,
				})
				if code != 1 || buf.String() != tc.wantLine {
					t.Fatalf("got code=%d stderr=%q, want code=1 stderr=%q", code, buf.String(), tc.wantLine)
				}
			})
		}
	})
}

func stalledPGConfig(t *testing.T) Config {
	t.Helper()
	fix := postgrestest.WriteFixture(t, "secret-pass\n")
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
	fix.Address = ln.Addr().String()
	return Config{
		Postgres:        fix.Config("orders", "orders_worker"),
		LogicalConsumer: "orders.created",
		Durable:         "ORDERS_CREATED",
		Generation:      "g1",
	}
}

func TestRunDistinguishesInternalStartupTimeoutFromParentDeadline(t *testing.T) {
	oteltest.IsolateGlobals(t)
	spec := validSpec()
	cfg := stalledPGConfig(t)

	t.Run("internal_startup_timeout_not_classified_as_startup_timeout", func(t *testing.T) {
		err := spec.run(t.Context(), cfg, 50*time.Millisecond)
		if err == nil {
			t.Fatal("run unexpectedly succeeded against stalled postgres")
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
		parent, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		err := spec.run(parent, cfg, 2*time.Second)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("parent deadline run = %v, want context.DeadlineExceeded", err)
		}
		if got := spec.reason(err); got != "startup_timeout" {
			t.Fatalf("reason(parent deadline) = %q, want startup_timeout", got)
		}
	})
}
