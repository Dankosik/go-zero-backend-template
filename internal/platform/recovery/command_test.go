package recovery_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"
)

type testApproval struct {
	Actor  string `json:"actor"`
	Action string `json:"action"`
}

type testConfig struct {
	Postgres     postgres.Config `json:"Postgres" yaml:"Postgres"`
	Operator     string          `json:"Operator" yaml:"Operator"`
	ApprovalFile string          `json:"ApprovalFile" yaml:"ApprovalFile"`
}

type failingMarshaler struct {
	marker string
}

func (f failingMarshaler) MarshalJSON() ([]byte, error) {
	return nil, errors.New("marshal failed: " + f.marker)
}

type failingWriter struct {
	marker string
}

func (w failingWriter) Write([]byte) (int, error) {
	return 0, errors.New("write failed: " + w.marker)
}

func TestLoadOneConfiguration(t *testing.T) {
	t.Parallel()
	type nestedCfg struct {
		Window *uint32 `yaml:"WindowSeconds"`
		Nested *struct {
			Limit int `yaml:"Limit"`
		} `yaml:"Nested"`
	}
	for _, tc := range []struct {
		name  string
		input string
		valid bool
	}{
		{"yaml", "WindowSeconds: 0\n", true},
		{"json", `{"WindowSeconds":0}`, true},
		{"nested", "WindowSeconds: 0\nNested:\n  Limit: 3\n", true},
		{"empty", "", false},
		{"null", "null\n", false},
		{"tilde", "~\n", false},
		{"empty_map", "{}\n", false},
		{"scalar", "123\n", false},
		{"sequence", "- WindowSeconds\n", false},
		{"second_yaml", "WindowSeconds: 0\n---\nWindowSeconds: 1", false},
		{"trailing_empty_doc", "WindowSeconds: 0\n---\n", false},
		{"second_json", `{"WindowSeconds":0} {"WindowSeconds":1}`, false},
		{"duplicate", "WindowSeconds: 0\nWindowSeconds: 1", false},
		{"nested_duplicate", "WindowSeconds: 0\nNested:\n  Limit: 1\n  Limit: 2\n", false},
		{"merged_duplicate", "WindowSeconds: 0\n<<: {WindowSeconds: 1}\n", false},
		{"wrong_case", "windowseconds: 0\n", false},
		{"unknown", "WindowSeconds: 0\nSecret: private-marker", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sentinel := uint32(99)
			c := nestedCfg{Window: &sentinel}
			path := filepath.Join(t.TempDir(), "config")
			if err := os.WriteFile(path, []byte(tc.input), 0o600); err != nil {
				t.Fatal(err)
			}
			err := recovery.Load(path, &c)
			if tc.valid {
				if err != nil || c.Window == nil || *c.Window != 0 {
					t.Fatalf("load %q: cfg=%+v err=%v", tc.input, c, err)
				}
				return
			}
			if !errors.Is(err, recovery.ErrConfig) {
				t.Fatalf("load %q: got %v, want ErrConfig", tc.input, err)
			}
			if c.Window == nil || *c.Window != sentinel {
				t.Fatalf("failed load %q mutated target: %+v", tc.input, c)
			}
		})
	}

	validPath := filepath.Join(t.TempDir(), "valid.yaml")
	if err := os.WriteFile(validPath, []byte("WindowSeconds: 0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var typedNil *nestedCfg
	m := map[string]any{}
	for _, target := range []any{nil, typedNil, nestedCfg{}, new(int), &m} {
		if err := recovery.Load(validPath, target); !errors.Is(err, recovery.ErrConfig) {
			t.Errorf("Load(%T) = %v, want ErrConfig", target, err)
		}
	}
}

func TestLoadRejectsNonRegularMissingAndUnreadable(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	var c struct {
		Window *uint32 `yaml:"WindowSeconds"`
	}

	if err := recovery.Load("", &c); !errors.Is(err, recovery.ErrConfig) {
		t.Fatalf("empty path got %v, want ErrConfig", err)
	}
	if err := recovery.Load(filepath.Join(dir, "missing.yaml"), &c); !errors.Is(err, recovery.ErrConfig) {
		t.Fatalf("missing path got %v, want ErrConfig", err)
	}
	if err := recovery.Load(dir, &c); !errors.Is(err, recovery.ErrConfig) {
		t.Fatalf("directory path got %v, want ErrConfig", err)
	}

	if os.Geteuid() != 0 {
		unreadable := filepath.Join(dir, "unreadable.yaml")
		if err := os.WriteFile(unreadable, []byte("WindowSeconds: 0\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(unreadable, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(unreadable, 0o600) })
		if err := recovery.Load(unreadable, &c); !errors.Is(err, recovery.ErrConfig) {
			t.Fatalf("unreadable path got %v, want ErrConfig", err)
		}
	}
}

func TestLoadApprovalGuardsPermissionsTypesAndDocuments(t *testing.T) {
	t.Parallel()
	const payload = `{"actor":"ops-1","action":"inspect"}`
	errDomain := errors.New("domain_invalid")
	actor := func(a testApproval) string { return a.Actor }
	validate := func(a testApproval) error {
		if a.Action != "inspect" {
			return errDomain
		}
		return nil
	}

	for _, mode := range []os.FileMode{0o600, 0o400, 0o500, 0o700} {
		t.Run("allowed_"+mode.String(), func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "approval.json")
			if err := os.WriteFile(path, []byte(payload), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(path, mode); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(path, 0o600) })
			got, err := recovery.LoadApproval(path, "ops-1", actor, validate)
			if err != nil || got.Actor != "ops-1" || got.Action != "inspect" {
				t.Fatalf("mode %o failed: %+v, %v", mode, got, err)
			}
		})
	}

	for _, mode := range []os.FileMode{0o640, 0o604, 0o644, 0o444, 0o440, 0o620, 0o601} {
		t.Run("rejected_"+mode.String(), func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "approval.json")
			if err := os.WriteFile(path, []byte(payload), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(path, mode); err != nil {
				t.Fatal(err)
			}
			if _, err := recovery.LoadApproval(path, "ops-1", actor, validate); !errors.Is(err, recovery.ErrApproval) {
				t.Fatalf("mode %o got %v, want ErrApproval", mode, err)
			}
		})
	}

	dir := t.TempDir()
	for name, path := range map[string]string{
		"empty":     "",
		"missing":   filepath.Join(dir, "missing.json"),
		"directory": dir,
	} {
		t.Run("path_"+name, func(t *testing.T) {
			if _, err := recovery.LoadApproval(path, "ops-1", actor, validate); !errors.Is(err, recovery.ErrApproval) {
				t.Fatalf("%s got %v, want ErrApproval", name, err)
			}
		})
	}

	if os.Geteuid() != 0 {
		t.Run("unreadable", func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "unreadable.json")
			if err := os.WriteFile(path, []byte(payload), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(path, 0o000); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(path, 0o600) })
			if _, err := recovery.LoadApproval(path, "ops-1", actor, validate); !errors.Is(err, recovery.ErrApproval) {
				t.Fatalf("unreadable approval got %v, want ErrApproval", err)
			}
		})
	}

	for name, body := range map[string]string{
		"empty":           "",
		"unknownField":    `{"actor":"ops-1","action":"inspect","extra":"private-marker"}`,
		"duplicateKey":    `{"actor":"ops-1","actor":"ops-1","action":"inspect"}`,
		"secondDocument":  `{"actor":"ops-1","action":"inspect"}{"actor":"ops-1","action":"inspect"}`,
		"trailingToken":   `{"actor":"ops-1","action":"inspect"} trailing`,
		"actorMismatch":   `{"actor":"ops-2","action":"inspect"}`,
		"actorWhitespace": `{"actor":"ops-1 ","action":"inspect"}`,
	} {
		t.Run("content_"+name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "approval.json")
			if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := recovery.LoadApproval(path, "ops-1", actor, validate); !errors.Is(err, recovery.ErrApproval) {
				t.Fatalf("%s got %v, want ErrApproval", name, err)
			}
		})
	}

	t.Run("domainValidationErrorPreserved", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "approval.json")
		if err := os.WriteFile(path, []byte(`{"actor":"ops-1","action":"forbidden"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := recovery.LoadApproval(path, "ops-1", actor, validate); !errors.Is(err, errDomain) {
			t.Fatalf("domain validation got %v, want %v", err, errDomain)
		}
	})
}

func TestRunApprovedRejectsBeforeExternalPrepareAndRedactsPrepareError(t *testing.T) {
	t.Parallel()
	const secret = "prepare-secret-marker"
	errDomain := errors.New("domain_denied")

	writeConfig := func(t *testing.T, operator, approvalPath string) string {
		t.Helper()
		raw, err := json.Marshal(testConfig{Operator: operator, ApprovalFile: approvalPath})
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "cfg.json")
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	t.Run("invalidApprovalNeverCallsPrepare", func(t *testing.T) {
		t.Parallel()
		approvalPath := filepath.Join(t.TempDir(), "approval.json")
		if err := os.WriteFile(approvalPath, []byte(`{"actor":"ops-1","action":"invalid"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		cfgPath := writeConfig(t, "ops-1", approvalPath)
		prepareCalls := 0
		_, err := recovery.RunApproved(t.Context(), recovery.ApprovedRun[testConfig, testApproval, string]{
			Owner: "mail",
			File:  cfgPath,
			Base: func(c *testConfig) recovery.Config {
				return recovery.Config{Postgres: c.Postgres, Operator: c.Operator, ApprovalFile: c.ApprovalFile}
			},
			Actor:    func(a testApproval) string { return a.Actor },
			Validate: func(testApproval) error { return errDomain },
			Prepare: func(testConfig) (func(context.Context, *pgxpool.Pool, testApproval) (string, error), error) {
				prepareCalls++
				return nil, nil
			},
		})
		if !errors.Is(err, errDomain) || prepareCalls != 0 {
			t.Fatalf("got err=%v prepareCalls=%d, want %v and 0", err, prepareCalls, errDomain)
		}
	})

	t.Run("prepareFailureReturnsUnavailableWithoutMarker", func(t *testing.T) {
		t.Parallel()
		approvalPath := filepath.Join(t.TempDir(), "approval.json")
		if err := os.WriteFile(approvalPath, []byte(`{"actor":"ops-1","action":"inspect"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		cfgPath := writeConfig(t, "ops-1", approvalPath)
		_, err := recovery.RunApproved(t.Context(), recovery.ApprovedRun[testConfig, testApproval, string]{
			Owner: "mail",
			File:  cfgPath,
			Base: func(c *testConfig) recovery.Config {
				return recovery.Config{Postgres: c.Postgres, Operator: c.Operator, ApprovalFile: c.ApprovalFile}
			},
			Actor:    func(a testApproval) string { return a.Actor },
			Validate: func(testApproval) error { return nil },
			Prepare: func(testConfig) (func(context.Context, *pgxpool.Pool, testApproval) (string, error), error) {
				return nil, errors.New("dependency init failed: " + secret)
			},
		})
		if !errors.Is(err, recovery.ErrUnavailable) || strings.Contains(err.Error(), secret) {
			t.Fatalf("got err=%v, want safe ErrUnavailable", err)
		}
	})
}

func TestExecuteFlagsOutputErrorsAndCancellation(t *testing.T) {
	t.Parallel()
	const marker = "execute-private-marker"
	errDenied := errors.New("custom_denied")
	errUnavailable := errors.New("custom_unavailable")
	mapErr := func(err error) error {
		if errors.Is(err, recovery.ErrUsage) {
			return errDenied
		}
		return errUnavailable
	}

	t.Run("flagErrorsAndExtraArgsNeverInvokeRun", func(t *testing.T) {
		t.Parallel()
		for name, args := range map[string][]string{
			"missing":      nil,
			"blank":        {"-f", "   "},
			"unknownFlag":  {"-" + marker},
			"extraArg":     {"-f", "/tmp/cfg.json", marker},
			"doubleDash":   {"-f", "/tmp/cfg.json", "--", marker},
			"missingValue": {"-f"},
			"repeated":     {"-f", "inspect.yaml", "-f", "apply.yaml"},
			"mixed":        {"-f", "inspect.yaml", "--f=" + marker},
			"emptyFirst":   {"-f=", "-f", "apply.yaml"},
		} {
			t.Run(name, func(t *testing.T) {
				var stdout, stderr bytes.Buffer
				calls := 0
				code := recovery.Execute(t.Context(), args, &stdout, &stderr, recovery.Command[map[string]string]{
					Name: "test-recover",
					Run: func(context.Context, string) (map[string]string, error) {
						calls++
						return nil, nil
					},
					PublicError: mapErr,
				})
				if code != 1 || calls != 0 || stdout.Len() != 0 || strings.TrimSpace(stderr.String()) != errDenied.Error() || strings.Contains(stderr.String(), marker) {
					t.Fatalf("%s: code=%d calls=%d stdout=%q stderr=%q", name, code, calls, stdout.String(), stderr.String())
				}
			})
		}
	})

	t.Run("successWritesJSONToStdoutAndCancelsRunContext", func(t *testing.T) {
		t.Parallel()
		var stdout, stderr bytes.Buffer
		var done <-chan struct{}
		code := recovery.Execute(t.Context(), []string{"-f", "cfg.yaml"}, &stdout, &stderr, recovery.Command[map[string]string]{
			Name:    "test-recover",
			Timeout: 2 * time.Second,
			Run: func(ctx context.Context, file string) (map[string]string, error) {
				done = ctx.Done()
				if file != "cfg.yaml" {
					return nil, errors.New("wrong file: " + file)
				}
				if _, ok := ctx.Deadline(); !ok {
					return nil, errors.New("missing timeout")
				}
				return map[string]string{"status": "ok"}, nil
			},
			PublicError: mapErr,
		})
		canceled := false
		if done != nil {
			select {
			case <-done:
				canceled = true
			default:
			}
		}
		if code != 0 || stderr.Len() != 0 || !canceled {
			t.Fatalf("code=%d stderr=%q canceled=%v", code, stderr.String(), canceled)
		}
		var out map[string]string
		if err := json.Unmarshal(stdout.Bytes(), &out); err != nil || out["status"] != "ok" {
			t.Fatalf("unexpected stdout %q: %v", stdout.String(), err)
		}
	})

	t.Run("confirmedResultSurvivesParentCancellation", func(t *testing.T) {
		t.Parallel()
		parent, cancel := context.WithCancel(t.Context())
		defer cancel()
		var stdout, stderr bytes.Buffer
		code := recovery.Execute(parent, []string{"--f=apply.yaml"}, &stdout, &stderr, recovery.Command[string]{
			Run: func(context.Context, string) (string, error) {
				cancel()
				return "applied", nil
			},
		})
		if code != 0 || stdout.String() != "\"applied\"\n" || stderr.Len() != 0 {
			t.Fatalf("code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
		}
	})

	t.Run("marshalAndWriteFailuresRedacted", func(t *testing.T) {
		t.Parallel()
		var stdout, stderr bytes.Buffer
		type failingReport struct {
			Status string           `json:"status"`
			Detail failingMarshaler `json:"detail"`
		}
		code := recovery.Execute(t.Context(), []string{"-f", "cfg.yaml"}, &stdout, &stderr, recovery.Command[failingReport]{
			Run: func(context.Context, string) (failingReport, error) {
				return failingReport{Status: "ok", Detail: failingMarshaler{marker: marker}}, nil
			},
			PublicError: mapErr,
		})
		if code != 1 || stdout.Len() != 0 || strings.TrimSpace(stderr.String()) != errUnavailable.Error() || strings.Contains(stderr.String(), marker) {
			t.Fatalf("marshal failure: code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
		}

		stderr.Reset()
		code = recovery.Execute(t.Context(), []string{"-f", "cfg.yaml"}, failingWriter{marker: marker}, &stderr, recovery.Command[map[string]string]{
			Run: func(context.Context, string) (map[string]string, error) {
				return map[string]string{"status": "ok"}, nil
			},
			PublicError: mapErr,
		})
		if code != 1 || strings.TrimSpace(stderr.String()) != errUnavailable.Error() || strings.Contains(stderr.String(), marker) {
			t.Fatalf("write failure: code=%d stderr=%q", code, stderr.String())
		}
	})

	t.Run("parentCancellationStopsRunAndRedacts", func(t *testing.T) {
		t.Parallel()
		parent, cancel := context.WithCancel(t.Context())
		defer cancel()
		var stdout, stderr bytes.Buffer
		var runCtxErr error
		code := recovery.Execute(parent, []string{"-f", "cfg.yaml"}, &stdout, &stderr, recovery.Command[map[string]string]{
			Timeout: 5 * time.Second,
			Run: func(ctx context.Context, _ string) (map[string]string, error) {
				cancel()
				<-ctx.Done()
				runCtxErr = ctx.Err()
				return nil, errors.New("canceled: " + marker)
			},
			PublicError: mapErr,
		})
		if !errors.Is(runCtxErr, context.Canceled) {
			t.Fatalf("run context err = %v, want context.Canceled", runCtxErr)
		}
		if code != 1 || stdout.Len() != 0 || strings.TrimSpace(stderr.String()) != errUnavailable.Error() || strings.Contains(stderr.String(), marker) {
			t.Fatalf("cancel failure: code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
		}
	})
}
