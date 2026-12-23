package contract_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestRecoveryBinariesSafeDiagnosticsAndInterrupt(t *testing.T) {
	t.Parallel()
	const (
		flagMarker     = "private-flag-marker"
		configMarker   = "private-config-marker"
		approvalMarker = "private-approval-marker"
		secretMarker   = "private-secret-marker"
		providerMarker = "private-provider-marker"
	)

	dir := t.TempDir()
	caPath := writeRecoveryTestCA(t, dir)
	passPath := filepath.Join(dir, "db.pass")
	if err := os.WriteFile(passPath, []byte(secretMarker+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	type target struct {
		name        string
		pkg         string
		owner       string
		denied      string
		unavailable string
		usesFile    bool
		makeConfig  func(t *testing.T, addr, approvalPath, badDepPath string) map[string]any
		makeApprove func() map[string]any
	}

	targets := []target{
		{
			name:        "mail-recover",
			pkg:         "./examples/booking/jobs/cmd/mail-recover",
			owner:       "booking",
			denied:      "mail_recovery_denied",
			unavailable: "mail_recovery_unavailable",
			usesFile:    true,
			makeConfig: func(t *testing.T, addr, approvalPath, badDepPath string) map[string]any {
				t.Helper()
				cfg := map[string]any{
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
				if badDepPath != "" {
					cfg["Mail"] = map[string]any{
						"BaseURL":    "https://127.0.0.1:1",
						"AccountID":  "acct-1",
						"APIKeyFile": badDepPath,
						"From":       "Booking <no-reply@example.test>",
					}
				}
				return cfg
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
			owner:       "payments",
			denied:      "payment_recovery_denied",
			unavailable: "payment_recovery_unavailable",
			usesFile:    true,
			makeConfig: func(t *testing.T, addr, approvalPath, badDepPath string) map[string]any {
				t.Helper()
				cfg := map[string]any{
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
				if badDepPath != "" {
					cfg["Provider"] = map[string]any{
						"BaseURL":    "https://127.0.0.1:1",
						"AccountID":  "acct-1",
						"APIKeyFile": badDepPath,
					}
				}
				return cfg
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
			owner:       "audit",
			denied:      "recovery_denied",
			unavailable: "recovery_unavailable",
			makeConfig: func(t *testing.T, addr, _, _ string) map[string]any {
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

	markers := []string{flagMarker, configMarker, approvalMarker, secretMarker, providerMarker}

	for _, tc := range targets {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			depsCmd := exec.CommandContext(t.Context(), "go", "list", "-deps", tc.pkg)
			depsCmd.Dir = "../.."
			depsOut, err := depsCmd.CombinedOutput()
			if err != nil {
				t.Fatalf("list deps %s: %v\n%s", tc.pkg, err, depsOut)
			}
			if bytes.Contains(depsOut, []byte("github.com/zeromicro/go-zero/core/proc")) {
				t.Fatalf("%s unexpectedly links go-zero/core/proc", tc.pkg)
			}

			bin := filepath.Join(t.TempDir(), tc.name)
			buildCmd := exec.CommandContext(t.Context(), "go", "build", "-o", bin, tc.pkg)
			buildCmd.Dir = "../.."
			if out, err := buildCmd.CombinedOutput(); err != nil {
				t.Fatalf("build %s: %v\n%s", tc.pkg, err, out)
			}

			runFail := func(t *testing.T, wantErr string, args ...string) {
				t.Helper()
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, bin, args...)
				cmd.Env = []string{}
				var stdout, stderr bytes.Buffer
				cmd.Stdout, cmd.Stderr = &stdout, &stderr
				err := cmd.Run()
				if err == nil || ctx.Err() != nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 1 {
					t.Fatalf("%s %v: want exit 1, got err=%v ctx=%v stdout=%q stderr=%q", tc.name, args, err, ctx.Err(), stdout.String(), stderr.String())
				}
				if stdout.Len() != 0 {
					t.Fatalf("%s %v wrote to stdout on failure: %q", tc.name, args, stdout.String())
				}
				gotStderr := strings.TrimSpace(stderr.String())
				if gotStderr != wantErr {
					t.Fatalf("%s %v stderr = %q, want %q", tc.name, args, gotStderr, wantErr)
				}
				for _, m := range markers {
					if strings.Contains(gotStderr, m) {
						t.Fatalf("%s %v leaked marker %q in stderr: %q", tc.name, args, m, gotStderr)
					}
				}
			}

			t.Run("unknownFlag", func(t *testing.T) {
				runFail(t, tc.denied, "-"+flagMarker)
			})
			t.Run("missingFlag", func(t *testing.T) {
				runFail(t, tc.denied)
			})
			t.Run("extraPositionalArg", func(t *testing.T) {
				cfgPath := writeRecoveryJSON(t, filepath.Join(t.TempDir(), "cfg.json"), map[string]any{}, 0o600)
				runFail(t, tc.denied, "-f", cfgPath, flagMarker)
			})
			t.Run("unknownConfigField", func(t *testing.T) {
				cfgPath := filepath.Join(t.TempDir(), "bad.yaml")
				if err := os.WriteFile(cfgPath, []byte("Secret: "+configMarker+"\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				runFail(t, tc.denied, "-f", cfgPath)
			})
			t.Run("secondConfigDocument", func(t *testing.T) {
				cfgPath := filepath.Join(t.TempDir(), "two.yaml")
				if err := os.WriteFile(cfgPath, []byte("Operator: ops\n---\nSecret: "+configMarker+"\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				runFail(t, tc.denied, "-f", cfgPath)
			})
			t.Run("missingConfigFile", func(t *testing.T) {
				runFail(t, tc.denied, "-f", filepath.Join(t.TempDir(), configMarker+".yaml"))
			})
			t.Run("configDirectoryAndFifo", func(t *testing.T) {
				d := t.TempDir()
				runFail(t, tc.denied, "-f", d)
				fifo := filepath.Join(d, configMarker+".fifo")
				if err := syscall.Mkfifo(fifo, 0o600); err != nil {
					t.Fatal(err)
				}
				runFail(t, tc.denied, "-f", fifo)
			})

			if tc.usesFile {
				t.Run("unknownApprovalField", func(t *testing.T) {
					badApproval := tc.makeApprove()
					badApproval["unexpected"] = approvalMarker
					approvalPath := writeRecoveryJSON(t, filepath.Join(t.TempDir(), "approval.json"), badApproval, 0o600)
					cfgPath := writeRecoveryJSON(t, filepath.Join(t.TempDir(), "cfg.json"), tc.makeConfig(t, "127.0.0.1:1", approvalPath, ""), 0o600)
					runFail(t, tc.denied, "-f", cfgPath)
				})
				t.Run("secondApprovalDocument", func(t *testing.T) {
					raw, err := json.Marshal(tc.makeApprove())
					if err != nil {
						t.Fatal(err)
					}
					approvalPath := filepath.Join(t.TempDir(), "two-approvals.json")
					if err := os.WriteFile(approvalPath, append(append(raw, '\n'), raw...), 0o600); err != nil {
						t.Fatal(err)
					}
					cfgPath := writeRecoveryJSON(t, filepath.Join(t.TempDir(), "cfg.json"), tc.makeConfig(t, "127.0.0.1:1", approvalPath, ""), 0o600)
					runFail(t, tc.denied, "-f", cfgPath)
				})
				t.Run("approvalPermissionsAndType", func(t *testing.T) {
					for _, badMode := range []os.FileMode{0o444, 0o640} {
						approvalPath := writeRecoveryJSON(t, filepath.Join(t.TempDir(), "approval.json"), tc.makeApprove(), 0o600)
						if err := os.Chmod(approvalPath, badMode); err != nil {
							t.Fatal(err)
						}
						cfgPath := writeRecoveryJSON(t, filepath.Join(t.TempDir(), "cfg.json"), tc.makeConfig(t, "127.0.0.1:1", approvalPath, ""), 0o600)
						runFail(t, tc.denied, "-f", cfgPath)
					}
					d := t.TempDir()
					fifo := filepath.Join(d, "approval.fifo")
					if err := syscall.Mkfifo(fifo, 0o600); err != nil {
						t.Fatal(err)
					}
					cfgPath := writeRecoveryJSON(t, filepath.Join(t.TempDir(), "cfg.json"), tc.makeConfig(t, "127.0.0.1:1", fifo, ""), 0o600)
					runFail(t, tc.denied, "-f", cfgPath)
				})
				t.Run("operatorActorMismatchBeforeBuild", func(t *testing.T) {
					approvalPath := writeRecoveryJSON(t, filepath.Join(t.TempDir(), "approval.json"), tc.makeApprove(), 0o600)
					missingKey := filepath.Join(t.TempDir(), providerMarker+".key")
					cfg := tc.makeConfig(t, "127.0.0.1:1", approvalPath, missingKey)
					cfg["Operator"] = "different-operator"
					cfgPath := writeRecoveryJSON(t, filepath.Join(t.TempDir(), "cfg.json"), cfg, 0o600)
					runFail(t, tc.denied, "-f", cfgPath)
				})
				t.Run("dependencyBuildFailureRedactsNestedError", func(t *testing.T) {
					approvalPath := writeRecoveryJSON(t, filepath.Join(t.TempDir(), "approval.json"), tc.makeApprove(), 0o600)
					missingKey := filepath.Join(t.TempDir(), providerMarker+".key")
					cfgPath := writeRecoveryJSON(t, filepath.Join(t.TempDir(), "cfg.json"), tc.makeConfig(t, "127.0.0.1:1", approvalPath, missingKey), 0o600)
					runFail(t, tc.unavailable, "-f", cfgPath)
				})
			}

			t.Run("sigtermInterruptWithoutProcSignalHandler", func(t *testing.T) {
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				defer ln.Close()
				accepted := make(chan net.Conn, 1)
				go func() {
					conn, acceptErr := ln.Accept()
					if acceptErr == nil {
						accepted <- conn
					}
				}()

				var approvalPath string
				if tc.usesFile {
					approvalPath = writeRecoveryJSON(t, filepath.Join(t.TempDir(), "approval.json"), tc.makeApprove(), 0o600)
				}
				cfgPath := writeRecoveryJSON(t, filepath.Join(t.TempDir(), "cfg.json"), tc.makeConfig(t, ln.Addr().String(), approvalPath, ""), 0o600)

				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, bin, "-f", cfgPath)
				cmd.Env = []string{}
				var stdout, stderr bytes.Buffer
				cmd.Stdout, cmd.Stderr = &stdout, &stderr
				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}
				var conn net.Conn
				select {
				case conn = <-accepted:
					defer conn.Close()
				case <-time.After(3 * time.Second):
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
					t.Fatalf("%s did not dial postgres before interrupt; stderr=%q", tc.name, stderr.String())
				}
				if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
					t.Fatal(err)
				}
				waitErr := cmd.Wait()
				if waitErr == nil || ctx.Err() != nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 1 {
					t.Fatalf("%s after SIGTERM: want exit 1, got err=%v ctx=%v stdout=%q stderr=%q", tc.name, waitErr, ctx.Err(), stdout.String(), stderr.String())
				}
				if stdout.Len() != 0 {
					t.Fatalf("%s wrote to stdout on SIGTERM: %q", tc.name, stdout.String())
				}
				stderrText := stderr.String()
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

func writeRecoveryTestCA(t *testing.T, dir string) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "recovery-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "ca.pem")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if err := os.WriteFile(path, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
