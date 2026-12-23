package resendworker_test

import (
	"context"
	"crypto/sha256"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/runtime"
)

type stubTransport struct {
	scope  string
	window time.Duration
}

func (s stubTransport) DedupeScope() string              { return s.scope }
func (s stubTransport) IdempotencyWindow() time.Duration { return s.window }
func (stubTransport) Prepare(mailworker.ProviderRequest) (mailworker.Outbound, error) {
	return mailworker.Outbound{
		RequestSHA256: sha256.Sum256([]byte("payload")),
		Send: func(context.Context) (mailworker.SendResult, error) {
			return mailworker.SendResult{}, nil
		},
	}, nil
}

func noopPrepareTx(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
	return mailworker.Cancel("noop"), nil
}

func TestMain(m *testing.M) {
	switch os.Getenv("RESENDWORKER_TEST_MAIN") {
	case "missing_callbacks":
		os.Args = []string{"worker"}
		resendworker.Local{}.Main("test", os.Getenv("RESENDWORKER_TEST_DEFAULT_CONFIG"))
		return
	case "default_config":
		os.Args = []string{"worker"}
		resendworker.Local{
			CheckAccess: func(context.Context, *pgxpool.Pool) error { return jobs.ErrAccess },
			PrepareTx:   noopPrepareTx,
		}.Main("test", os.Getenv("RESENDWORKER_TEST_DEFAULT_CONFIG"))
		return
	case "flag_f_config":
		os.Args = []string{"worker", "-f", os.Getenv("RESENDWORKER_TEST_CONFIG")}
		resendworker.Local{
			CheckAccess: func(context.Context, *pgxpool.Pool) error { return jobs.ErrAccess },
			PrepareTx:   noopPrepareTx,
		}.Main("test", os.Getenv("RESENDWORKER_TEST_DEFAULT_CONFIG"))
		return
	}
	os.Exit(m.Run())
}

func TestLocalRejectsMissingCallbacks(t *testing.T) {
	pool := &pgxpool.Pool{}
	tr := stubTransport{scope: "resend|https://api.resend.com|acct-1", window: time.Hour}
	checkCalls := 0
	countingCheck := func(context.Context, *pgxpool.Pool) error {
		checkCalls++
		return nil
	}

	cases := []struct {
		name  string
		local resendworker.Local
	}{
		{name: "zero_value", local: resendworker.Local{}},
		{name: "missing_prepare_tx", local: resendworker.Local{CheckAccess: countingCheck}},
		{name: "missing_check_access", local: resendworker.Local{PrepareTx: noopPrepareTx}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.local.Run(t.Context(), pool, tr, 1, time.Second); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("Run returned %v, want jobs.ErrRegistry", err)
			}
			if err := tc.local.RunWithConfig(t.Context(), pool, resendworker.Config{}); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("RunWithConfig returned %v, want jobs.ErrRegistry", err)
			}
		})
	}
	if checkCalls != 0 {
		t.Fatalf("CheckAccess called %d times when callbacks were incomplete", checkCalls)
	}
}

func TestLocalRunValidatesInputsBeforeCheckAccess(t *testing.T) {
	checkCalls := 0
	src := resendworker.Local{
		CheckAccess: func(context.Context, *pgxpool.Pool) error {
			checkCalls++
			return nil
		},
		PrepareTx: noopPrepareTx,
	}
	pool := &pgxpool.Pool{}
	validTransport := stubTransport{scope: "resend|https://api.resend.com|acct-1", window: time.Hour}

	cases := []struct {
		name        string
		ctx         context.Context
		pool        *pgxpool.Pool
		transport   mailworker.Transport
		maxWorkers  int
		sendTimeout time.Duration
		wantErr     error
	}{
		{
			name:        "nil_pool",
			ctx:         t.Context(),
			pool:        nil,
			transport:   validTransport,
			maxWorkers:  1,
			sendTimeout: time.Second,
			wantErr:     jobs.ErrRegistry,
		},
		{
			name:        "nil_transport",
			ctx:         t.Context(),
			pool:        pool,
			transport:   nil,
			maxWorkers:  1,
			sendTimeout: time.Second,
			wantErr:     jobs.ErrRegistry,
		},
		{
			name:        "negative_max_workers",
			ctx:         t.Context(),
			pool:        pool,
			transport:   validTransport,
			maxWorkers:  -1,
			sendTimeout: time.Second,
			wantErr:     jobs.ErrRegistry,
		},
		{
			name:        "negative_send_timeout",
			ctx:         t.Context(),
			pool:        pool,
			transport:   validTransport,
			maxWorkers:  1,
			sendTimeout: -time.Millisecond,
			wantErr:     jobs.ErrRegistry,
		},
		{
			name:        "excessive_send_timeout",
			ctx:         t.Context(),
			pool:        pool,
			transport:   validTransport,
			maxWorkers:  1,
			sendTimeout: 8 * time.Second,
			wantErr:     jobs.ErrRegistry,
		},
		{
			name:        "positive_window_without_scope",
			ctx:         t.Context(),
			pool:        pool,
			transport:   stubTransport{scope: "", window: time.Hour},
			maxWorkers:  1,
			sendTimeout: time.Second,
			wantErr:     jobs.ErrRegistry,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := src.Run(tc.ctx, tc.pool, tc.transport, tc.maxWorkers, tc.sendTimeout); !errors.Is(err, tc.wantErr) {
				t.Fatalf("Run returned %v, want %v", err, tc.wantErr)
			}
		})
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := src.Run(canceled, pool, validTransport, 1, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled Run returned %v, want context.Canceled", err)
	}
	if checkCalls != 0 {
		t.Fatalf("CheckAccess called %d times for invalid inputs", checkCalls)
	}
}

func TestLocalRunChecksSourceAccessWithStartupTimeout(t *testing.T) {
	var sawDeadline bool
	var remaining time.Duration
	src := resendworker.Local{
		CheckAccess: func(ctx context.Context, _ *pgxpool.Pool) error {
			deadline, ok := ctx.Deadline()
			sawDeadline = ok
			remaining = time.Until(deadline)
			return jobs.ErrAccess
		},
		PrepareTx: noopPrepareTx,
	}
	tr := stubTransport{scope: "resend|https://api.resend.com|acct-1", window: time.Hour}
	if err := src.Run(t.Context(), &pgxpool.Pool{}, tr, 0, 2*time.Second); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("source access failure returned %v, want jobs.ErrAccess", err)
	}
	if !sawDeadline || remaining <= 0 || remaining > 5*time.Second {
		t.Fatalf("unexpected startup access deadline: ok=%v remaining=%v", sawDeadline, remaining)
	}

	parent, cancel := context.WithCancel(t.Context())
	cancelSrc := resendworker.Local{
		CheckAccess: func(context.Context, *pgxpool.Pool) error {
			cancel()
			return jobs.ErrAccess
		},
		PrepareTx: noopPrepareTx,
	}
	if err := cancelSrc.Run(parent, &pgxpool.Pool{}, tr, 1, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("parent cancellation during source access returned %v, want context.Canceled", err)
	}
}

func TestLocalRunWithConfigBuildsTransportAndRejectsInvalidMail(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()

	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.crt")
	keyPath := filepath.Join(dir, "api_key")
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, []byte("re_test_key\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	checkCalls := 0
	src := resendworker.Local{
		CheckAccess: func(context.Context, *pgxpool.Pool) error {
			checkCalls++
			return jobs.ErrAccess
		},
		PrepareTx: noopPrepareTx,
	}

	badCfg := resendworker.Config{
		Mail: resend.Config{
			BaseURL:    "http://127.0.0.1:8080",
			AccountID:  "acct-1",
			APIKeyFile: keyPath,
			From:       "Team <no-reply@example.test>",
		},
	}
	if err := src.RunWithConfig(t.Context(), &pgxpool.Pool{}, badCfg); !errors.Is(err, jobs.ErrConfig) {
		t.Fatalf("invalid mail config returned %v, want jobs.ErrConfig", err)
	}
	if checkCalls != 0 {
		t.Fatalf("CheckAccess called %d times on invalid mail config", checkCalls)
	}

	validCfg := resendworker.Config{
		Mail: resend.Config{
			BaseURL:    srv.URL,
			AccountID:  "acct-1",
			APIKeyFile: keyPath,
			CAFile:     caPath,
			From:       "Team <no-reply@example.test>",
		},
	}
	if err := src.RunWithConfig(t.Context(), &pgxpool.Pool{}, validCfg); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("valid mail config returned %v, want jobs.ErrAccess", err)
	}
	if checkCalls != 1 {
		t.Fatalf("CheckAccess called %d times, want 1", checkCalls)
	}
}

func TestConfigLoadsYAMLAndExposesTelemetry(t *testing.T) {
	dir := t.TempDir()
	minimalPath := filepath.Join(dir, "minimal.yaml")
	minimalYAML := `Postgres:
  Address: postgres.test:5432
  Database: booking
  User: booking_worker
  PasswordFile: /config/password
  CAFile: /config/ca.crt
  MaxConns: 8
Mail:
  BaseURL: https://127.0.0.1:9444
  AccountID: booking-local
  APIKeyFile: /config/mail_api_key
  CAFile: /config/mail.crt
  From: Booking <no-reply@example.test>
`
	if err := os.WriteFile(minimalPath, []byte(minimalYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	var minimal resendworker.Config
	if err := local.LoadWithOptional(minimalPath, &minimal); err != nil {
		t.Fatalf("minimal worker YAML failed to load: %v", err)
	}
	if minimal.Postgres.Database != "booking" || minimal.Postgres.User != "booking_worker" ||
		minimal.Mail.AccountID != "booking-local" || minimal.Mail.WorkerLimit() != 2 ||
		minimal.Mail.Timeout() != 5*time.Second || minimal.Telemetry != nil {
		t.Fatalf("unexpected minimal config: %+v", minimal)
	}

	withTelPath := filepath.Join(dir, "telemetry.yaml")
	withTelYAML := minimalYAML + `Telemetry:
  Endpoint: https://otel.example.test:4318
  CAFile: /config/otel-ca.crt
  SampleRatio: 0.5
`
	if err := os.WriteFile(withTelPath, []byte(withTelYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	var withTel resendworker.Config
	if err := local.LoadWithOptional(withTelPath, &withTel); err != nil {
		t.Fatalf("telemetry worker YAML failed to load: %v", err)
	}
	if withTel.Telemetry == nil || withTel.Telemetry.Endpoint != "https://otel.example.test:4318" {
		t.Fatalf("unexpected telemetry config: %+v", withTel.Telemetry)
	}

	unknownPath := filepath.Join(dir, "unknown.yaml")
	if err := os.WriteFile(unknownPath, []byte(minimalYAML+"Extra: true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var rejected resendworker.Config
	if err := local.LoadWithOptional(unknownPath, &rejected); err == nil {
		t.Fatal("unknown YAML field unexpectedly loaded")
	}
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

func TestMainDefaultConfigFlagFAndMissingCallbacks(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()

	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.crt")
	passPath := filepath.Join(dir, "password")
	keyPath := filepath.Join(dir, "api_key")
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(passPath, []byte("secret-worker-pass\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, []byte("re_test_key\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	validYAML := filepath.Join(dir, "valid.yaml")
	validContent := fmt.Sprintf(`Postgres:
  Address: 127.0.0.1:5432
  Database: test
  User: test_worker
  PasswordFile: %s
  CAFile: %s
  MaxConns: 1
Mail:
  BaseURL: %s
  AccountID: acct-1
  APIKeyFile: %s
  CAFile: %s
  From: Test <no-reply@example.test>
`, passPath, caPath, srv.URL, keyPath, caPath)
	if err := os.WriteFile(validYAML, []byte(validContent), 0o600); err != nil {
		t.Fatal(err)
	}
	badYAML := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(badYAML, []byte("Postgres:\n  Address: 127.0.0.1:5432\nUnknownField: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	badTelYAML := filepath.Join(dir, "bad-telemetry.yaml")
	const telSecretMarker = "SECRET_RESEND_OTLP_ENDPOINT"
	badTelContent := validContent + "Telemetry:\n  Enabled: true\n  Endpoint: https://" + telSecretMarker + ".test:4318\n  SampleRatio: 1\n"
	if err := os.WriteFile(badTelYAML, []byte(badTelContent), 0o600); err != nil {
		t.Fatal(err)
	}

	baseEnv := cleanPGEnv(os.Environ())
	cases := []struct {
		name       string
		mode       string
		defaultCfg string
		flagCfg    string
		wantStderr string
	}{
		{
			name:       "missing_callbacks_fails_before_loading_valid_config",
			mode:       "missing_callbacks",
			defaultCfg: validYAML,
			wantStderr: "test jobs failed job_registry_invalid",
		},
		{
			name:       "default_config_loaded_without_flag_f",
			mode:       "default_config",
			defaultCfg: validYAML,
			wantStderr: "test jobs failed job_access_check_failed",
		},
		{
			name:       "flag_f_overrides_valid_default_with_bad_config",
			mode:       "flag_f_config",
			defaultCfg: validYAML,
			flagCfg:    badYAML,
			wantStderr: "test jobs failed worker_config_invalid",
		},
		{
			name:       "flag_f_overrides_bad_default_with_valid_config",
			mode:       "flag_f_config",
			defaultCfg: badYAML,
			flagCfg:    validYAML,
			wantStderr: "test jobs failed job_access_check_failed",
		},
		{
			name:       "invalid_enabled_telemetry_fails_before_access_check",
			mode:       "flag_f_config",
			defaultCfg: validYAML,
			flagCfg:    badTelYAML,
			wantStderr: "test jobs failed worker_config_invalid",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), exe)
			cmd.Env = append(append([]string(nil), baseEnv...),
				"RESENDWORKER_TEST_MAIN="+tc.mode,
				"RESENDWORKER_TEST_DEFAULT_CONFIG="+tc.defaultCfg,
				"RESENDWORKER_TEST_CONFIG="+tc.flagCfg,
			)
			out, runErr := cmd.CombinedOutput()
			if runErr == nil || !strings.Contains(string(out), tc.wantStderr) {
				t.Fatalf("%s: got err=%v out=%q, want stderr containing %q", tc.name, runErr, out, tc.wantStderr)
			}
			if strings.Contains(string(out), telSecretMarker) {
				t.Fatalf("%s: output leaked telemetry endpoint secret: %q", tc.name, out)
			}
		})
	}
}
