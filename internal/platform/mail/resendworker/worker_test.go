package resendworker_test

import (
	"bytes"
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	mailworker "example.com/backend/internal/platform/mail/worker"
)

type stubSender struct{}

func (stubSender) Send(context.Context, mail.Message) (mail.Receipt, error) {
	return mail.Receipt{Provider: "stub", MessageID: "msg-1"}, nil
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

func TestLocalRunValidationStartupAccessAndConfig(t *testing.T) {
	pool := &pgxpool.Pool{}
	sender := stubSender{}

	t.Run("missing_callbacks_rejected_before_check_access", func(t *testing.T) {
		checkCalls := 0
		countingCheck := func(context.Context, *pgxpool.Pool) error {
			checkCalls++
			return nil
		}
		for name, local := range map[string]resendworker.Local{
			"zero_value":           {},
			"missing_prepare_tx":   {CheckAccess: countingCheck},
			"missing_check_access": {PrepareTx: noopPrepareTx},
		} {
			if err := local.Run(t.Context(), pool, sender, 1, time.Second); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("%s Run = %v, want jobs.ErrRegistry", name, err)
			}
			if err := local.RunWithConfig(t.Context(), pool, resendworker.Config{}); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("%s RunWithConfig = %v, want jobs.ErrRegistry", name, err)
			}
		}
		if checkCalls != 0 {
			t.Fatalf("CheckAccess called %d times when callbacks were incomplete", checkCalls)
		}
	})

	t.Run("invalid_inputs_rejected_before_check_access", func(t *testing.T) {
		checkCalls := 0
		src := resendworker.Local{
			CheckAccess: func(context.Context, *pgxpool.Pool) error {
				checkCalls++
				return nil
			},
			PrepareTx: noopPrepareTx,
		}
		for _, tc := range []struct {
			name        string
			pool        *pgxpool.Pool
			sender      mailworker.Sender
			maxWorkers  int
			sendTimeout time.Duration
		}{
			{"nil_pool", nil, sender, 1, time.Second},
			{"nil_sender", pool, nil, 1, time.Second},
			{"negative_max_workers", pool, sender, -1, time.Second},
			{"negative_send_timeout", pool, sender, 1, -time.Millisecond},
			{"excessive_send_timeout", pool, sender, 1, 8 * time.Second},
		} {
			if err := src.Run(t.Context(), tc.pool, tc.sender, tc.maxWorkers, tc.sendTimeout); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("%s Run = %v, want jobs.ErrRegistry", tc.name, err)
			}
		}
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if err := src.Run(canceled, pool, sender, 1, time.Second); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled Run = %v, want context.Canceled", err)
		}
		if checkCalls != 0 {
			t.Fatalf("CheckAccess called %d times for invalid inputs", checkCalls)
		}
	})

	t.Run("startup_access_uses_timeout_and_preserves_parent_cancel", func(t *testing.T) {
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
		if err := src.Run(t.Context(), pool, sender, 0, 2*time.Second); !errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("source access failure = %v, want jobs.ErrAccess", err)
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
		if err := cancelSrc.Run(parent, pool, sender, 1, time.Second); !errors.Is(err, context.Canceled) {
			t.Fatalf("parent cancellation during source access = %v, want context.Canceled", err)
		}
	})

	t.Run("run_with_config_validates_mail_before_check_access", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		defer srv.Close()
		dir := t.TempDir()
		caPath := filepath.Join(dir, "ca.crt")
		keyPath := filepath.Join(dir, "api_key")
		if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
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
				APIKeyFile: keyPath,
				From:       "Team <no-reply@example.test>",
			},
		}
		if err := src.RunWithConfig(t.Context(), pool, badCfg); !errors.Is(err, jobs.ErrConfig) || !errors.Is(err, resend.ErrConfig) || checkCalls != 0 {
			t.Fatalf("invalid mail config = %v (checkCalls=%d), want both config errors and zero access checks", err, checkCalls)
		}
		validCfg := resendworker.Config{
			Mail: resend.Config{
				BaseURL:    srv.URL,
				APIKeyFile: keyPath,
				CAFile:     caPath,
				From:       "Team <no-reply@example.test>",
			},
			MaxWorkers: 2,
		}
		if err := src.RunWithConfig(t.Context(), pool, validCfg); !errors.Is(err, jobs.ErrAccess) || checkCalls != 1 {
			t.Fatalf("valid mail config = %v (checkCalls=%d), want jobs.ErrAccess and 1", err, checkCalls)
		}
	})
}

func cleanPGEnv(env []string) []string {
	return slices.DeleteFunc(slices.Clone(env), func(entry string) bool {
		return strings.HasPrefix(entry, "PG")
	})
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
  APIKeyFile: %s
  CAFile: %s
  From: Test <no-reply@example.test>
MaxWorkers: 2
`, passPath, caPath, srv.URL, keyPath, caPath)
	if err := os.WriteFile(validYAML, []byte(validContent), 0o600); err != nil {
		t.Fatal(err)
	}
	badYAML := filepath.Join(dir, "bad.yaml")
	if err := os.WriteFile(badYAML, []byte("Postgres:\n  Address: 127.0.0.1:5432\nUnknownField: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	badMailYAML := filepath.Join(dir, "bad-mail.yaml")
	const mailCanary = "SECRET_RESEND_INVALID_SENDER"
	badMailContent := strings.Replace(validContent, "Test <no-reply@example.test>", mailCanary, 1)
	if err := os.WriteFile(badMailYAML, []byte(badMailContent), 0o600); err != nil {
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
		name               string
		mode               string
		defaultCfg         string
		flagCfg            string
		wantStderr         string
		wantMailDiagnostic int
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
			name:               "invalid_mail_keeps_stderr_and_logs_one_diagnostic",
			mode:               "flag_f_config",
			defaultCfg:         validYAML,
			flagCfg:            badMailYAML,
			wantStderr:         "test jobs failed worker_config_invalid",
			wantMailDiagnostic: 1,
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
			cmd.Env = slices.Concat(baseEnv, []string{
				"RESENDWORKER_TEST_MAIN=" + tc.mode,
				"RESENDWORKER_TEST_DEFAULT_CONFIG=" + tc.defaultCfg,
				"RESENDWORKER_TEST_CONFIG=" + tc.flagCfg,
			})
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			stdout, runErr := cmd.Output()
			if exit, ok := errors.AsType[*exec.ExitError](runErr); !ok || exit.ExitCode() != 1 || stderr.String() != tc.wantStderr+"\n" {
				t.Fatalf("got err=%v stderr=%q, want exit 1 and %q", runErr, stderr.String(), tc.wantStderr+"\n")
			}
			if count := bytes.Count(stdout, []byte("mail sender configuration failed")); count != tc.wantMailDiagnostic {
				t.Fatalf("got %d mail configuration diagnostics, want %d", count, tc.wantMailDiagnostic)
			}
			for _, canary := range []string{mailCanary, telSecretMarker, keyPath, caPath, passPath, "re_test_key", "secret-worker-pass"} {
				if bytes.Contains(stdout, []byte(canary)) || strings.Contains(stderr.String(), canary) {
					t.Fatal("worker output leaked a config value")
				}
			}
		})
	}
}
