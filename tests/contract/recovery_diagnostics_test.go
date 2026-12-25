package contract_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/probe"
)

func TestRecoveryBinariesSafeDiagnosticsAndInterrupt(t *testing.T) {
	t.Parallel()
	const (
		flagMarker     = "private-flag-marker"
		approvalMarker = "private-approval-marker"
		secretMarker   = "private-secret-marker"
	)

	dir := t.TempDir()
	if err := mtls.Write(dir); err != nil {
		t.Fatal(err)
	}
	caPath := filepath.Join(dir, "ca.pem")
	passPath := filepath.Join(dir, "db.pass")
	if err := os.WriteFile(passPath, []byte(secretMarker+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	type target struct {
		name        string
		pkg         string
		denied      string
		unavailable string
		usesFile    bool
		makeConfig  func(t *testing.T, addr, approvalPath string) map[string]any
		makeApprove func() map[string]any
	}

	targets := []target{
		{
			name:        "mail-recover",
			pkg:         "./examples/booking/jobs/cmd/mail-recover",
			denied:      "mail_recovery_denied",
			unavailable: "mail_recovery_unavailable",
			usesFile:    true,
			makeConfig: func(t *testing.T, addr, approvalPath string) map[string]any {
				t.Helper()
				return map[string]any{
					"Postgres": map[string]any{
						"Address":      addr,
						"Database":     "booking",
						"User":         "booking_worker",
						"PasswordFile": passPath,
						"CAFile":       caPath,
						"MaxConns":     2,
					},
					"Operator":     "ops-booking",
					"ApprovalFile": approvalPath,
				}
			},
			makeApprove: func() map[string]any {
				return map[string]any{
					"decision_id": "10000000-0000-4000-8000-000000000001",
					"delivery_id": "20000000-0000-4000-8000-000000000002",
					"action":      "inspect",
					"actor":       "ops-booking",
					"reason":      approvalMarker,
				}
			},
		},
		{
			name:        "payment-recover",
			pkg:         "./examples/payments/cmd/payment-recover",
			denied:      "payment_recovery_denied",
			unavailable: "payment_recovery_unavailable",
			usesFile:    true,
			makeConfig: func(t *testing.T, addr, approvalPath string) map[string]any {
				t.Helper()
				return map[string]any{
					"Postgres": map[string]any{
						"Address":      addr,
						"Database":     "payments",
						"User":         "payments_worker",
						"PasswordFile": passPath,
						"CAFile":       caPath,
						"MaxConns":     2,
					},
					"Operator":     "ops-pay",
					"ApprovalFile": approvalPath,
				}
			},
			makeApprove: func() map[string]any {
				return map[string]any{
					"decision_id": "10000000-0000-7000-8000-0000000000aa",
					"payment_id":  "20000000-0000-7000-8000-0000000000bb",
					"action":      "inspect",
					"actor":       "ops-pay",
					"reason":      approvalMarker,
				}
			},
		},
		{
			name:        "audit-redrive",
			pkg:         "./examples/messaging/audit/cmd/audit-redrive",
			denied:      "recovery_denied",
			unavailable: "recovery_unavailable",
			makeConfig: func(t *testing.T, addr, _ string) map[string]any {
				t.Helper()
				return map[string]any{
					"Postgres": map[string]any{
						"Address":      addr,
						"Database":     "audit",
						"User":         "audit_worker",
						"PasswordFile": passPath,
						"CAFile":       caPath,
						"MaxConns":     2,
					},
					"Approval": map[string]any{
						"ID":         "10000000-0000-4000-8000-000000000001",
						"Actor":      "ops-audit",
						"Consumer":   "audit.order_drafted",
						"CaseID":     "20000000-0000-4000-8000-000000000002",
						"Action":     "inspect",
						"Reason":     approvalMarker,
						"Budget":     0,
						"AttemptID":  "",
						"Dependents": "",
					},
				}
			},
		},
	}

	markers := []string{flagMarker, approvalMarker, secretMarker}

	for _, tc := range targets {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			depsCmd := exec.CommandContext(t.Context(), "go", "list", "-deps", tc.pkg)
			depsCmd.Dir = "../.."
			depsOut, err := depsCmd.CombinedOutput()
			if err != nil {
				t.Fatalf("list deps %s: %v\n%s", tc.pkg, err, depsOut)
			}
			for line := range bytes.Lines(depsOut) {
				if bytes.Equal(bytes.TrimSpace(line), []byte("github.com/zeromicro/go-zero/core/proc")) {
					t.Fatalf("%s unexpectedly links go-zero/core/proc", tc.pkg)
				}
			}

			bin := filepath.Join(t.TempDir(), tc.name)
			buildCmd := exec.CommandContext(t.Context(), "go", "build", "-o", bin, tc.pkg)
			buildCmd.Dir = "../.."
			if out, err := buildCmd.CombinedOutput(); err != nil {
				t.Fatalf("build %s: %v\n%s", tc.pkg, err, out)
			}

			t.Run("deniedErrorMappingRedactsArgs", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, bin, "-"+flagMarker)
				cmd.Env = []string{}
				var stdout, stderr bytes.Buffer
				cmd.Stdout, cmd.Stderr = &stdout, &stderr
				err := cmd.Run()
				exitErr, ok := errors.AsType[*exec.ExitError](err)
				if ctx.Err() != nil || !ok || exitErr.ExitCode() != 1 {
					t.Fatalf("%s: want exit 1, got err=%v ctx=%v stdout=%q stderr=%q", tc.name, err, ctx.Err(), stdout.String(), stderr.String())
				}
				if stdout.Len() != 0 {
					t.Fatalf("%s wrote to stdout on failure: %q", tc.name, stdout.String())
				}
				gotStderr := strings.TrimSpace(stderr.String())
				if gotStderr != tc.denied {
					t.Fatalf("%s stderr = %q, want %q", tc.name, gotStderr, tc.denied)
				}
			})

			t.Run("sigtermInterruptWithoutProcSignalHandler", func(t *testing.T) {
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				accepted := make(chan net.Conn, 1)
				var acceptWG sync.WaitGroup
				acceptWG.Go(func() {
					conn, acceptErr := ln.Accept()
					if acceptErr == nil {
						accepted <- conn
					}
				})
				defer func() {
					_ = ln.Close()
					acceptWG.Wait()
					select {
					case conn := <-accepted:
						_ = conn.Close()
					default:
					}
				}()

				var approvalPath string
				if tc.usesFile {
					approvalPath = writeRecoveryJSON(t, filepath.Join(t.TempDir(), "approval.json"), tc.makeApprove(), 0o600)
				}
				cfgPath := writeRecoveryJSON(t, filepath.Join(t.TempDir(), "cfg.json"), tc.makeConfig(t, ln.Addr().String(), approvalPath), 0o600)

				proc := probe.StartProcess(t, probe.ProcessConfig{
					Env:       []string{},
					WaitDelay: 5 * time.Second,
				}, bin, "-f", cfgPath)
				select {
				case conn := <-accepted:
					defer conn.Close()
				case <-proc.Done():
					t.Fatalf("%s exited before dialing postgres: stdout=%q stderr=%q", tc.name, proc.Stdout(), proc.Stderr())
				case <-time.After(3 * time.Second):
					t.Fatalf("%s did not dial postgres before interrupt; stderr=%q", tc.name, proc.Stderr())
				}
				if err := proc.Signal(syscall.SIGTERM); err != nil {
					t.Fatal(err)
				}
				waitCtx, cancelWait := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancelWait()
				waitErr := proc.WaitContext(waitCtx)
				exitErr, ok := errors.AsType[*exec.ExitError](waitErr)
				if waitCtx.Err() != nil || !ok || exitErr.ExitCode() != 1 {
					t.Fatalf("%s after SIGTERM: want exit 1, got err=%v ctx=%v stdout=%q stderr=%q", tc.name, waitErr, waitCtx.Err(), proc.Stdout(), proc.Stderr())
				}
				if proc.Stdout() != "" {
					t.Fatalf("%s wrote to stdout on SIGTERM: %q", tc.name, proc.Stdout())
				}
				stderrText := proc.Stderr()
				if !strings.Contains(stderrText, tc.unavailable) {
					t.Fatalf("%s stderr on SIGTERM = %q, want %q", tc.name, stderrText, tc.unavailable)
				}
				for _, forbidden := range append([]string{"Got signal", "shutting down...", "Still alive"}, markers...) {
					if strings.Contains(stderrText, forbidden) {
						t.Fatalf("%s leaked %q on SIGTERM: %q", tc.name, forbidden, stderrText)
					}
				}
			})
		})
	}
}

func writeRecoveryJSON(t *testing.T, path string, value any, perm os.FileMode) string {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, perm); err != nil {
		t.Fatal(err)
	}
	return path
}
