//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/paymenttest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestPaymentsStandaloneAdoption(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOENV", "off")
	t.Setenv("GOFLAGS", "")
	t.Setenv("GOTOOLCHAIN", "local")

	root, err := filepath.Abs("../../..")
	check(t, err)
	dir := t.TempDir()
	binDir := t.TempDir()
	runtimeDir := t.TempDir()

	for _, rel := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql"} {
		data, readErr := os.ReadFile(filepath.Join(root, rel))
		check(t, readErr)
		dst := filepath.Join(dir, rel)
		check(t, os.MkdirAll(filepath.Dir(dst), 0o750))
		check(t, os.WriteFile(dst, data, 0o600))
	}

	platformDirs := []string{
		"internal/platform/endpoint",
		"internal/platform/idempotency",
		"internal/platform/jobs",
		"internal/platform/postgres",
		"internal/platform/providerhttp",
		"internal/platform/recovery",
		"internal/platform/runtime",
		"internal/platform/secretfile",
		"internal/platform/telemetry",
		"internal/platform/tlsroots",
		"internal/platform/web",
	}
	for _, rel := range platformDirs {
		copyTreeForAdoption(t, filepath.Join(root, rel), filepath.Join(dir, rel), nil)
	}
	copyTreeForAdoption(t, filepath.Join(root, "examples", "payments"), filepath.Join(dir, "services", "payments"), map[string]bool{
		"events":      true,
		"integration": true,
	})

	runInDir(t, dir, "go", "mod", "edit", "-module=example.com/acme-payments")

	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() || !strings.HasSuffix(path, ".go") {
			return walkErr
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		updated := strings.ReplaceAll(string(raw), "example.com/backend/examples/payments", "example.com/acme-payments/services/payments")
		updated = strings.ReplaceAll(updated, "example.com/backend/", "example.com/acme-payments/")
		if updated != string(raw) {
			return os.WriteFile(path, []byte(updated), 0o600)
		}
		return nil
	})
	check(t, err)

	runInDir(t, dir, "go", "mod", "tidy")
	adoptiontest.Product(t, dir, "github.com/nats-io/", "golang.org/x/oauth2", "github.com/alicebob/miniredis/")
	runInDir(t, dir, "go", "mod", "verify")

	testResult := adoptiontest.RunGoTestResult(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./..."},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/endpoint", Test: "TestTarget"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/idempotency", Test: "TestKey"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/jobs", Test: "TestServeWithRejectsInvalidConfigAndNilHooks"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/jobs/enqueue", Test: "TestTraceMetadataInjectsAndPreservesExistingFields"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/jobs/migrate", Test: "TestRiverRequiresWorker"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/postgres", Test: "TestCommitOutcome"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/postgres/migrate", Test: "TestMigrationRoles"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/providerhttp", Test: "TestParseHTTPSBaseURLAndNewClientValidation"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/recovery", Test: "TestLoadOneConfiguration"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/runtime", Test: "TestServerConfig"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/runtime/correlation", Test: "TestParseTraceparentMatchesOTelExtractor"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/telemetry", Test: "TestConfigValidation"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/web", Test: "TestDecodeRejectsUnsupportedRepresentation"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/enqueue", Test: "TestSpecValidation"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/enqueue", Test: "TestReasonErrorsImplementJobReason"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/httpprovider", Test: "TestClientConfigAndDedupeScopeExcludesSecret"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/worker", Test: "TestWorkerValidation"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/recover", Test: "TestApprovalValidation"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/recover", Test: "TestLoadApprovalSecurityGuards"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/internal/app", Test: "TestMountedPaymentValidationGuards"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/internal/app", Test: "TestConfigRejectsTimeoutBelowWriteReserve"},
	)
	for _, excluded := range []string{"events", "integration"} {
		if _, statErr := os.Stat(filepath.Join(dir, "services", "payments", excluded)); !errors.Is(statErr, fs.ErrNotExist) {
			t.Fatalf("adopted standalone payments unexpectedly contains %s (err=%v)", excluded, statErr)
		}
	}
	for _, pkg := range testResult.Packages {
		if strings.Contains(pkg, "/events") || strings.Contains(pkg, "/integration") {
			t.Fatalf("unexpected non-standalone test package executed: %s", pkg)
		}
	}
	expectedTestPkgs := packagesWithTests(t, dir)
	if !slices.Equal(testResult.Packages, expectedTestPkgs) {
		t.Fatalf("executed packages = %v, want all packages with tests %v", testResult.Packages, expectedTestPkgs)
	}
	t.Logf("payments standalone executed %d packages (%d tests/subtests)", len(testResult.Packages), len(testResult.Tests))

	bins := []struct {
		name      string
		pkg       string
		forbidden []string
		exact     []string
	}{
		{"payments-api", "./services/payments/cmd/api", []string{
			"example.com/acme-payments/internal/platform/providerhttp",
			"example.com/acme-payments/services/payments/httpprovider",
			"example.com/acme-payments/services/payments/worker",
			"example.com/acme-payments/services/payments/recover",
			"example.com/acme-payments/services/payments/provider",
			"example.com/acme-payments/services/payments/events",
		}, []string{
			"example.com/acme-payments/internal/platform/jobs",
			"example.com/acme-payments/internal/platform/jobs/migrate",
		}},
		{"payments-worker", "./services/payments/cmd/worker", []string{
			"example.com/acme-payments/services/payments/events",
		}, nil},
		{"payment-recover", "./services/payments/cmd/payment-recover", []string{
			"github.com/zeromicro/go-zero/core/proc",
			"example.com/acme-payments/services/payments/events",
		}, nil},
		{"payments-migrate", "./services/payments/cmd/migrate", []string{
			"example.com/acme-payments/internal/platform/providerhttp",
			"example.com/acme-payments/services/payments/httpprovider",
			"example.com/acme-payments/services/payments/events",
			"github.com/zeromicro/go-zero/rest",
		}, nil},
	}
	for _, b := range bins {
		outBin := filepath.Join(binDir, b.name)
		runInDir(t, dir, "go", "build", "-mod=readonly", "-o", outBin, b.pkg)
		modules := adoptiontest.Binary(t, outBin)
		modules.Reject(t, "github.com/nats-io/", "github.com/alicebob/miniredis/")
		if modules.Has("github.com/pressly/goose/v3") != (b.name == "payments-migrate") {
			t.Fatalf("unexpected Goose dependency in %s", b.name)
		}
		deps := adoptiontest.Paths(strings.Fields(runInDir(t, dir, "go", "list", "-mod=readonly", "-deps", b.pkg)))
		deps.Reject(t, "example.com/backend", "example.com/backend/", "github.com/nats-io/", "github.com/alicebob/miniredis/")
		if b.name != "payments-migrate" {
			deps.Reject(t, "github.com/pressly/goose/v3", "github.com/pressly/goose/v3/")
		}
		deps.Reject(t, b.exact...)
		for _, bad := range b.forbidden {
			deps.Reject(t, bad, bad+"/")
		}
	}

	verifyPaymentsStandaloneRuntime(t, dir, binDir, runtimeDir)
}

func verifyPaymentsStandaloneRuntime(t *testing.T, productDir, binDir, runtimeDir string) {
	t.Helper()
	serviceDir := filepath.Join(productDir, "services", "payments")
	migrateBin := filepath.Join(binDir, "payments-migrate")
	apiBin := filepath.Join(binDir, "payments-api")
	workerBin := filepath.Join(binDir, "payments-worker")
	recoverBin := filepath.Join(binDir, "payment-recover")

	var plan struct {
		Roles []string `json:"roles"`
		River *struct {
			Line   string `json:"line"`
			Target int    `json:"target"`
		} `json:"river"`
	}
	planOut := strings.TrimSpace(runInDir(t, serviceDir, migrateBin, "--plan"))
	if err := json.Unmarshal([]byte(planOut), &plan); err != nil ||
		!slices.Equal(plan.Roles, []string{"app", "worker"}) ||
		plan.River == nil || plan.River.Line != "main" || plan.River.Target < 1 {
		t.Fatalf("unexpected standalone payments-migrate --plan output: %s (err=%v)", planOut, err)
	}

	for _, tc := range []struct {
		name   string
		binary string
		want   string
	}{
		{"api_missing_flag", apiBin, "configuration_invalid"},
		{"worker_missing_flag_at_changed_root", workerBin, "worker_config_invalid"},
		{"recover_missing_flag", recoverBin, "payment_recovery_denied"},
	} {
		out, err := runCommandCleanPG(t, productDir, tc.binary)
		if err == nil || !strings.Contains(out, tc.want) {
			t.Fatalf("%s without -f got err=%v out=%q, want error containing %q", tc.name, err, out, tc.want)
		}
	}

	cluster := pgtest.StartFrom(t, productDir)
	cluster.Prepare(t, "payments", "app,worker")
	cluster.Prepare(t, "provider", "app")

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	payAdmin, err := pgx.Connect(ctx, cluster.AdminDSN("payments"))
	check(t, err)
	defer payAdmin.Close(context.Background())

	provAdmin, err := pgx.Connect(ctx, cluster.AdminDSN("provider"))
	check(t, err)
	defer provAdmin.Close(context.Background())
	check(t, paymenttest.Provision(ctx, provAdmin))

	migCfg := cluster.Config("payments_migrator")
	for _, want := range []string{"applied=5", "applied=0"} {
		out, migErr := runCommandCleanPG(t, serviceDir, migrateBin,
			"DATA_ADDRESS="+migCfg.Address,
			"DATA_PASSWORD_FILE="+migCfg.PasswordFile,
			"DATA_CA_FILE="+migCfg.CAFile,
		)
		if migErr != nil || strings.TrimSpace(out) != want {
			t.Fatalf("adopted payments-migrate got %q (err=%v), want %q", strings.TrimSpace(out), migErr, want)
		}
	}

	var hasOutbox bool
	check(t, payAdmin.QueryRow(ctx, "SELECT to_regclass('app.outbox_publication') IS NOT NULL").Scan(&hasOutbox))
	if hasOutbox {
		t.Fatal("standalone payments migration unexpectedly created app.outbox_publication")
	}

	provPool, err := postgres.NewPool(ctx, "provider", cluster.Config("provider_app"))
	check(t, err)
	t.Cleanup(provPool.Close)
	sim := paymenttest.Start(t, provPool)

	tenantID := uuid.Must(uuid.NewV7()).String()
	principalID := uuid.Must(uuid.NewV7()).String()
	reservationID := uuid.Must(uuid.NewV7()).String()
	orderID := uuid.Must(uuid.NewV7()).String()
	idemKey := uuid.Must(uuid.NewV7()).String()

	apiAddr := freePort(t)
	appCfg := cluster.Config("payments_app")
	apiCfgFile := filepath.Join(runtimeDir, "api.yaml")
	check(t, os.WriteFile(apiCfgFile, []byte(fmt.Sprintf(`Profile: local
ListenOn: %s
TimeoutMillis: 2000
MaxBytes: 4096
MaxConcurrent: 16
TenantID: %s
PrincipalID: %s
Postgres:
  Address: %s
  Database: %s
  User: %s
  PasswordFile: %s
  CAFile: %s
  MaxConns: 4
`, apiAddr, tenantID, principalID, appCfg.Address, appCfg.Database, appCfg.User, appCfg.PasswordFile, appCfg.CAFile)), 0o600))

	apiLogs := &syncBuffer{}
	apiCmd := exec.CommandContext(t.Context(), apiBin, "-f", apiCfgFile)
	apiCmd.Dir = productDir
	apiCmd.Env = cleanPGEnv(os.Environ())
	apiCmd.Stdout, apiCmd.Stderr = apiLogs, apiLogs
	check(t, apiCmd.Start())
	apiStopped := false
	t.Cleanup(func() {
		if !apiStopped {
			_ = apiCmd.Process.Signal(syscall.SIGTERM)
			_ = apiCmd.Wait()
		}
	})

	baseURL := "http://" + apiAddr
	waitReady(t, baseURL, apiLogs)

	badStatus, _, _ := postPayment(t, baseURL, uuid.Must(uuid.NewV7()).String(), map[string]any{
		"reservation_id": uuid.Must(uuid.NewV7()).String(),
		"order_id":       orderID,
		"amount_minor":   1500,
		"currency":       "usd",
		"payment_token":  "tok_adopt_bad",
	})
	if badStatus != http.StatusBadRequest {
		t.Fatalf("invalid currency returned %d, want 400", badStatus)
	}

	status, body, loc := postPayment(t, baseURL, idemKey, map[string]any{
		"reservation_id": reservationID,
		"order_id":       orderID,
		"amount_minor":   1500,
		"currency":       "USD",
		"payment_token":  "tok_adopt_ok",
	})
	if status != http.StatusAccepted {
		t.Fatalf("POST /v1/payments = %d body=%s, want 202", status, body)
	}
	var accepted struct {
		PaymentID string `json:"payment_id"`
	}
	check(t, json.Unmarshal(body, &accepted))
	if accepted.PaymentID == "" || loc != "/v1/payments/"+accepted.PaymentID {
		t.Fatalf("unexpected accepted response body=%s location=%q", body, loc)
	}
	getStatus, view := getPayment(t, baseURL, accepted.PaymentID)
	if getStatus != http.StatusOK || view.Status != "pending" {
		t.Fatalf("GET /v1/payments/%s = %d status=%q, want 200 pending", accepted.PaymentID, getStatus, view.Status)
	}

	workerPG := cluster.Config("payments_worker")
	simCfg := sim.Config()
	workerCfgFile := filepath.Join(runtimeDir, "worker.yaml")
	check(t, os.WriteFile(workerCfgFile, []byte(fmt.Sprintf(`Postgres:
  Address: %s
  Database: %s
  User: %s
  PasswordFile: %s
  CAFile: %s
  MaxConns: 4
Provider:
  ProviderName: %s
  BaseURL: %s
  AccountID: %s
  APIKeyFile: %s
  CAFile: %s
  RequestTimeoutMillis: 3000
  MaxWorkers: 2
`, workerPG.Address, workerPG.Database, workerPG.User, workerPG.PasswordFile, workerPG.CAFile,
		simCfg.ProviderName, simCfg.BaseURL, simCfg.AccountID, simCfg.APIKeyFile, simCfg.CAFile)), 0o600))

	workerLogs := &syncBuffer{}
	workerCmd := exec.CommandContext(t.Context(), workerBin, "-f", workerCfgFile)
	workerCmd.Dir = productDir
	workerCmd.Env = cleanPGEnv(os.Environ())
	workerCmd.Stdout, workerCmd.Stderr = workerLogs, workerLogs
	check(t, workerCmd.Start())
	workerStopped := false
	t.Cleanup(func() {
		if !workerStopped {
			_ = workerCmd.Process.Signal(syscall.SIGTERM)
			_ = workerCmd.Wait()
		}
	})

	deadline := time.Now().Add(20 * time.Second)
	for {
		var settled bool
		err := payAdmin.QueryRow(ctx, `SELECT p.status = 'succeeded'
			AND EXISTS (SELECT 1 FROM app.payment_facts f WHERE f.payment_id = p.payment_id AND f.outcome = 'succeeded')
			FROM app.payments p WHERE p.payment_id = $1`, accepted.PaymentID).Scan(&settled)
		if err == nil && settled {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("adopted payments-worker did not settle payment %s (err=%v)\nworker logs:\n%s", accepted.PaymentID, err, workerLogs.String())
		}
		time.Sleep(50 * time.Millisecond)
	}

	check(t, workerCmd.Process.Signal(syscall.SIGTERM))
	workerErr := workerCmd.Wait()
	workerStopped = true
	if workerErr != nil {
		t.Fatalf("adopted payments-worker did not drain cleanly: %v\n%s", workerErr, workerLogs.String())
	}

	check(t, apiCmd.Process.Signal(syscall.SIGTERM))
	apiErr := apiCmd.Wait()
	apiStopped = true
	if apiErr != nil {
		t.Fatalf("adopted payments-api did not drain cleanly: %v\n%s", apiErr, apiLogs.String())
	}

	approvalFile := filepath.Join(runtimeDir, "approval.json")
	approvalBytes, err := json.Marshal(map[string]any{
		"decision_id": uuid.Must(uuid.NewV7()).String(),
		"payment_id":  accepted.PaymentID,
		"action":      "inspect",
		"actor":       "op-adoption",
		"reason":      "verify standalone payment-recover with explicit -f",
	})
	check(t, err)
	check(t, os.WriteFile(approvalFile, approvalBytes, 0o600))

	recoverCfgFile := filepath.Join(runtimeDir, "recover.yaml")
	check(t, os.WriteFile(recoverCfgFile, []byte(fmt.Sprintf(`Postgres:
  Address: %s
  Database: %s
  User: %s
  PasswordFile: %s
  CAFile: %s
  MaxConns: 2
Operator: op-adoption
ApprovalFile: %s
`, workerPG.Address, workerPG.Database, workerPG.User, workerPG.PasswordFile, workerPG.CAFile, approvalFile)), 0o600))

	recoverCmd := exec.CommandContext(t.Context(), recoverBin, "-f", recoverCfgFile)
	recoverCmd.Dir = productDir
	recoverCmd.Env = cleanPGEnv(os.Environ())
	var recoverStdout, recoverStderr bytes.Buffer
	recoverCmd.Stdout = &recoverStdout
	recoverCmd.Stderr = &recoverStderr
	if err := recoverCmd.Run(); err != nil {
		t.Fatalf("adopted payment-recover -f failed: %v\nstdout: %s\nstderr: %s", err, recoverStdout.String(), recoverStderr.String())
	}
	if strings.TrimSpace(recoverStderr.String()) != "" {
		t.Fatalf("adopted payment-recover wrote unexpected stderr: %q", recoverStderr.String())
	}
	var report struct {
		PaymentID string `json:"payment_id"`
		Status    string `json:"status"`
	}
	check(t, json.Unmarshal(recoverStdout.Bytes(), &report))
	if report.PaymentID != accepted.PaymentID || report.Status != "succeeded" {
		t.Fatalf("unexpected payment-recover report: %+v", report)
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

func runCommandCleanPG(t *testing.T, dir, binary string, extraEnv ...string) (string, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), binary)
	cmd.Dir = dir
	cmd.Env = append(cleanPGEnv(os.Environ()), extraEnv...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func copyTreeForAdoption(t *testing.T, src, dst string, skipDirs map[string]bool) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if d.IsDir() {
			if skipDirs != nil && skipDirs[d.Name()] {
				return filepath.SkipDir
			}
			return os.MkdirAll(filepath.Join(dst, rel), 0o750)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dst, rel), data, 0o600)
	})
	check(t, err)
}

func packagesWithTests(t *testing.T, dir string) []string {
	t.Helper()
	pkgs := strings.Fields(runInDir(t, dir, "go", "list", "-mod=readonly", "-f", "{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}}{{end}}", "./..."))
	slices.Sort(pkgs)
	return pkgs
}

func runInDir(t *testing.T, dir, name string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), name, args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s %v failed: %v\n%s", name, args, err, out)
	}
	return string(out)
}
