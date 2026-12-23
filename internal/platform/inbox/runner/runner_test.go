package runner

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"

	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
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

func TestMain(m *testing.M) {
	switch os.Getenv("INBOX_RUNNER_TEST_MAIN") {
	case "invalid_spec":
		os.Args = []string{"subscriber"}
		Subscriber{}.Main(os.Getenv("INBOX_RUNNER_TEST_DEFAULT_CONFIG"))
		return
	case "extra_args":
		os.Args = []string{"subscriber", "-f", os.Getenv("INBOX_RUNNER_TEST_CONFIG"), "extra"}
		validSpec().Main(os.Getenv("INBOX_RUNNER_TEST_DEFAULT_CONFIG"))
		return
	case "flag_f_config":
		os.Args = []string{"subscriber", "-f", os.Getenv("INBOX_RUNNER_TEST_CONFIG")}
		validSpec().Main(os.Getenv("INBOX_RUNNER_TEST_DEFAULT_CONFIG"))
		return
	case "default_config_used":
		os.Args = []string{"subscriber"}
		spec := validSpec()
		spec.Apply = func(string) (inbox.Apply, error) { return nil, ErrAccess }
		spec.Main(os.Getenv("INBOX_RUNNER_TEST_DEFAULT_CONFIG"))
		return
	}
	os.Exit(m.Run())
}

func TestSubscriberValidationAndConfigLoading(t *testing.T) {
	applyCalls := 0
	countingApply := func(string) (inbox.Apply, error) {
		applyCalls++
		return func(context.Context, pgx.Tx, inbox.Delivery) error { return nil }, nil
	}
	validCfg := Config{LogicalConsumer: "orders.created", Durable: "ORDERS_CREATED", Generation: "g1"}

	badSpecs := []struct {
		name string
		spec Subscriber
	}{
		{"zero_value", Subscriber{}},
		{"missing_owner", Subscriber{ServiceName: "a", Stream: "S", Subject: "s", CheckAccess: noopCheckAccess, Apply: countingApply}},
		{"padded_owner", Subscriber{Owner: " a ", ServiceName: "a", Stream: "S", Subject: "s", CheckAccess: noopCheckAccess, Apply: countingApply}},
		{"invalid_service_name", Subscriber{Owner: "a", ServiceName: "Bad Name", Stream: "S", Subject: "s", CheckAccess: noopCheckAccess, Apply: countingApply}},
		{"too_long_service_name", Subscriber{Owner: "a", ServiceName: strings.Repeat("a", 65), Stream: "S", Subject: "s", CheckAccess: noopCheckAccess, Apply: countingApply}},
		{"missing_stream", Subscriber{Owner: "a", ServiceName: "a", Subject: "s", CheckAccess: noopCheckAccess, Apply: countingApply}},
		{"padded_stream", Subscriber{Owner: "a", ServiceName: "a", Stream: " S ", Subject: "s", CheckAccess: noopCheckAccess, Apply: countingApply}},
		{"missing_subject", Subscriber{Owner: "a", ServiceName: "a", Stream: "S", CheckAccess: noopCheckAccess, Apply: countingApply}},
		{"padded_subject", Subscriber{Owner: "a", ServiceName: "a", Stream: "S", Subject: " s ", CheckAccess: noopCheckAccess, Apply: countingApply}},
		{"missing_check_access", Subscriber{Owner: "a", ServiceName: "a", Stream: "S", Subject: "s", Apply: countingApply}},
		{"missing_apply", Subscriber{Owner: "a", ServiceName: "a", Stream: "S", Subject: "s", CheckAccess: noopCheckAccess}},
	}
	for _, tc := range badSpecs {
		t.Run("spec/"+tc.name, func(t *testing.T) {
			if err := tc.spec.Run(t.Context(), validCfg); !errors.Is(err, ErrConfig) {
				t.Fatalf("Run(%s) = %v, want ErrConfig", tc.name, err)
			}
		})
	}
	if applyCalls != 0 {
		t.Fatalf("Apply called %d times on invalid specs", applyCalls)
	}

	spec := validSpec()
	spec.Apply = countingApply
	badConfigs := []struct {
		name string
		cfg  Config
	}{
		{"empty", Config{}},
		{"empty_logical_consumer", Config{Durable: "D", Generation: "g1"}},
		{"empty_durable", Config{LogicalConsumer: "orders.created", Generation: "g1"}},
		{"empty_generation", Config{LogicalConsumer: "orders.created", Durable: "D"}},
		{"padded_logical_consumer", Config{LogicalConsumer: " orders.created ", Durable: "D", Generation: "g1"}},
		{"padded_durable", Config{LogicalConsumer: "orders.created", Durable: " D ", Generation: "g1"}},
		{"padded_generation", Config{LogicalConsumer: "orders.created", Durable: "D", Generation: " g1 "}},
	}
	for _, tc := range badConfigs {
		t.Run("config/"+tc.name, func(t *testing.T) {
			if err := spec.Run(t.Context(), tc.cfg); !errors.Is(err, ErrConfig) {
				t.Fatalf("Run(%s) = %v, want ErrConfig", tc.name, err)
			}
		})
	}
	if applyCalls != 0 {
		t.Fatalf("Apply called %d times on invalid configs", applyCalls)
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

	cfgPath := validYAMLFile(t)
	var loaded Config
	if err := local.LoadWithOptional(cfgPath, &loaded); err != nil {
		t.Fatalf("LoadWithOptional valid YAML: %v", err)
	}
	if loaded.LogicalConsumer != "orders.created" || loaded.Durable != "ORDERS_CREATED" || loaded.Generation != "g1" || loaded.Telemetry != nil {
		t.Fatalf("unexpected loaded config: %+v", loaded)
	}

	withTel := filepath.Join(t.TempDir(), "telemetry.yaml")
	baseBytes, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	telYAML := string(baseBytes) + "Telemetry:\n  Enabled: false\n  Endpoint: otel.test:4318\n"
	if err := os.WriteFile(withTel, []byte(telYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	var loadedTel Config
	if err := local.LoadWithOptional(withTel, &loadedTel); err != nil {
		t.Fatalf("LoadWithOptional with Telemetry: %v", err)
	}
	if loadedTel.Telemetry == nil || loadedTel.Telemetry.Endpoint != "otel.test:4318" {
		t.Fatalf("unexpected Telemetry config: %+v", loadedTel.Telemetry)
	}

	unknownYAML := filepath.Join(t.TempDir(), "unknown.yaml")
	if err := os.WriteFile(unknownYAML, append(baseBytes, []byte("UnknownField: 1\n")...), 0o600); err != nil {
		t.Fatal(err)
	}
	var rejected Config
	if err := local.LoadWithOptional(unknownYAML, &rejected); err == nil {
		t.Fatal("unknown YAML field loaded")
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
	mustNotWrap := func(t *testing.T) func() {
		t.Helper()
		return func() {
			t.Fatal("wrapped must not be called without context cancellation")
		}
	}

	t.Run("invalid_spec_calls_stop", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		stopped := false
		var stderr bytes.Buffer
		code := (Subscriber{}).execute(
			ctx,
			func() { stopped = true; cancel() },
			nil,
			mustNotWrap(t),
			cfgPath,
			0,
			func(context.Context, Config) error {
				t.Fatal("runFn must not run on invalid spec")
				return nil
			},
			&stderr,
		)
		want := "subscriber failed " + ErrConfig.Error() + "\n"
		if code != 1 || !stopped || ctx.Err() == nil || stderr.String() != want {
			t.Fatalf("got code=%d stopped=%v stderr=%q want=%q", code, stopped, stderr.String(), want)
		}
	})

	t.Run("missing_config_calls_stop", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		stopped := false
		var stderr bytes.Buffer
		code := spec.execute(
			ctx,
			func() { stopped = true; cancel() },
			nil,
			mustNotWrap(t),
			filepath.Join(t.TempDir(), "missing.yaml"),
			0,
			func(context.Context, Config) error {
				t.Fatal("runFn must not run on missing config")
				return nil
			},
			&stderr,
		)
		want := "orders subscriber failed " + ErrConfig.Error() + "\n"
		if code != 1 || !stopped || ctx.Err() == nil || stderr.String() != want {
			t.Fatalf("got code=%d stopped=%v stderr=%q want=%q", code, stopped, stderr.String(), want)
		}
	})

	t.Run("extra_args_calls_stop", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		stopped := false
		var stderr bytes.Buffer
		code := spec.execute(
			ctx,
			func() { stopped = true; cancel() },
			nil,
			mustNotWrap(t),
			cfgPath,
			1,
			func(context.Context, Config) error {
				t.Fatal("runFn must not run on extra args")
				return nil
			},
			&stderr,
		)
		want := "orders subscriber failed " + ErrConfig.Error() + "\n"
		if code != 1 || !stopped || stderr.String() != want {
			t.Fatalf("got code=%d stopped=%v stderr=%q want=%q", code, stopped, stderr.String(), want)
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
		{"jetstream_consumer", jetstream.ErrConsumer, jetstream.ErrConsumer.Error()},
		{"jetstream_unavailable", jetstream.ErrUnavailable, jetstream.ErrUnavailable.Error()},
		{"joined_unavailable_and_drain", errors.Join(jetstream.ErrUnavailable, jetstream.ErrDrain), jetstream.ErrUnavailable.Error()},
		{"joined_consumer_and_drain", errors.Join(jetstream.ErrConsumer, jetstream.ErrDrain), jetstream.ErrConsumer.Error()},
		{"startup_canceled", context.Canceled, "startup_canceled"},
		{"joined_canceled_and_drain", errors.Join(context.Canceled, jetstream.ErrDrain), "startup_canceled"},
		{"startup_timeout", context.DeadlineExceeded, "startup_timeout"},
		{"jetstream_drain", jetstream.ErrDrain, jetstream.ErrDrain.Error()},
		{"unexpected_error_redacted", errors.New("raw sql secret"), "orders_subscriber_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			stopped := false
			var stderr bytes.Buffer
			code := spec.execute(
				ctx,
				func() { stopped = true; cancel() },
				nil,
				mustNotWrap(t),
				cfgPath,
				0,
				func(context.Context, Config) error { return tc.runErr },
				&stderr,
			)
			wantLine := "orders subscriber failed " + tc.wantReason + "\n"
			if code != 1 || !stopped || ctx.Err() == nil || stderr.String() != wantLine {
				t.Fatalf("%s got code=%d stopped=%v stderr=%q want=%q", tc.name, code, stopped, stderr.String(), wantLine)
			}
		})
	}

	t.Run("startup_cancellation_distinct_from_clean_drain", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		stopped := false
		wrappedCalled := false
		var stderr bytes.Buffer
		code := spec.execute(
			ctx,
			func() { stopped = true; cancel() },
			nil,
			func() { wrappedCalled = true },
			cfgPath,
			0,
			func(context.Context, Config) error {
				cancel()
				return context.Canceled
			},
			&stderr,
		)
		want := "orders subscriber failed startup_canceled\n"
		if code != 1 || !stopped || !wrappedCalled || stderr.String() != want {
			t.Fatalf("startup cancel got code=%d stopped=%v wrapped=%v stderr=%q want=%q", code, stopped, wrappedCalled, stderr.String(), want)
		}
	})

	t.Run("clean_stop_during_processing_exits_zero_after_wrapup", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		stopped := false
		wrappedCalled := false
		var stderr bytes.Buffer
		code := spec.execute(
			ctx,
			func() { stopped = true; cancel() },
			nil,
			func() { wrappedCalled = true },
			cfgPath,
			0,
			func(context.Context, Config) error {
				cancel()
				return nil
			},
			&stderr,
		)
		if code != 0 || !stopped || !wrappedCalled || stderr.Len() != 0 {
			t.Fatalf("clean stop got code=%d stopped=%v wrapped=%v stderr=%q", code, stopped, wrappedCalled, stderr.String())
		}
	})

	t.Run("already_done_exits_cleanly_and_stops", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		close(done)
		stopped := false
		var stderr bytes.Buffer
		code := spec.execute(
			ctx,
			func() { stopped = true; cancel() },
			done,
			mustNotWrap(t),
			cfgPath,
			0,
			func(context.Context, Config) error {
				t.Fatal("runFn must not run when proc already done")
				return nil
			},
			&stderr,
		)
		if code != 0 || !stopped || stderr.Len() != 0 {
			t.Fatalf("already done got code=%d stopped=%v stderr=%q", code, stopped, stderr.String())
		}
	})
}

func TestMainFlagsAndInvalidSpec(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := validYAMLFile(t)
	badYAML := filepath.Join(t.TempDir(), "bad.yaml")
	if err := os.WriteFile(badYAML, []byte("Unknown: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var baseEnv []string
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "PG") {
			baseEnv = append(baseEnv, entry)
		}
	}

	for _, tc := range []struct {
		name       string
		mode       string
		defaultCfg string
		flagCfg    string
		wantStderr string
	}{
		{
			name:       "invalid_spec",
			mode:       "invalid_spec",
			defaultCfg: cfgPath,
			wantStderr: "subscriber failed " + ErrConfig.Error(),
		},
		{
			name:       "extra_args",
			mode:       "extra_args",
			defaultCfg: cfgPath,
			flagCfg:    cfgPath,
			wantStderr: "orders subscriber failed " + ErrConfig.Error(),
		},
		{
			name:       "flag_f_overrides_default",
			mode:       "flag_f_config",
			defaultCfg: cfgPath,
			flagCfg:    badYAML,
			wantStderr: "orders subscriber failed " + ErrConfig.Error(),
		},
		{
			name:       "default_config_used_without_flag",
			mode:       "default_config_used",
			defaultCfg: cfgPath,
			wantStderr: "orders subscriber failed " + ErrAccess.Error(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), exe)
			cmd.Env = append(append([]string(nil), baseEnv...),
				"INBOX_RUNNER_TEST_MAIN="+tc.mode,
				"INBOX_RUNNER_TEST_DEFAULT_CONFIG="+tc.defaultCfg,
				"INBOX_RUNNER_TEST_CONFIG="+tc.flagCfg,
			)
			out, runErr := cmd.CombinedOutput()
			if runErr == nil || !strings.Contains(string(out), tc.wantStderr) {
				t.Fatalf("%s got err=%v out=%q, want stderr containing %q", tc.name, runErr, out, tc.wantStderr)
			}
		})
	}
}
