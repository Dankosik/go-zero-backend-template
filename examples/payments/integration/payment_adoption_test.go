//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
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
		"internal/platform/pgapi",
		"internal/platform/postgres",
		"internal/platform/regfile",
		"internal/platform/runtime",
		"internal/platform/secretfile",
		"internal/platform/telemetry",
		"internal/platform/tlsroots",
		"internal/platform/web",
		"internal/platform/worker",
	}
	for _, rel := range platformDirs {
		adoptiontest.CopyTreeSkip(t, filepath.Join(root, rel), filepath.Join(dir, rel), nil)
	}
	adoptiontest.CopyTreeSkip(t, filepath.Join(root, "examples", "payments"), filepath.Join(dir, "services", "payments"), map[string]bool{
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
	adoptiontest.Product(t, dir, "github.com/nats-io/", "golang.org/x/oauth2")
	runInDir(t, dir, "go", "mod", "verify")

	testResult := adoptiontest.RunGoTestResult(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./..."},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/endpoint", Test: "TestTarget"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/idempotency", Test: "TestKey"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/jobs", Test: "TestServeRejectsInvalidConfigAndNilHooks"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/jobs/enqueue", Test: "TestTraceMetadataInjectsAndPreservesExistingFields"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/jobs/migrate", Test: "TestRiverApplyRejectsInvalidInputsAndPreservesContext"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/postgres", Test: "TestCommitOutcome"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/postgres/migrate", Test: "TestMigrationRoles"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/regfile", Test: "TestReadAcceptsRegularFilesAndSymlinks"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/runtime", Test: "TestServerConfig"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/runtime", Test: "TestLoadStrictnessPointersMapsAndSideEffectFree"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/runtime/correlation", Test: "TestParseTraceparentMatchesOTelExtractor"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/telemetry", Test: "TestConfigValidation"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/web", Test: "TestDecodeRejectsUnsupportedRepresentation"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/internal/platform/worker", Test: "TestRunLifecycleAndDrainTimeoutLeakGuard"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/enqueue", Test: "TestSpecValidation"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/worker", Test: "TestReasonErrorsImplementJobReason"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/worker", Test: "TestWorkerValidation"},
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
			"example.com/acme-payments/services/payments/worker",
			"example.com/acme-payments/services/payments/events",
		}, []string{
			"example.com/acme-payments/internal/platform/jobs",
			"example.com/acme-payments/internal/platform/jobs/migrate",
		}},
		{"payments-worker", "./services/payments/cmd/worker", []string{
			"example.com/acme-payments/services/payments/events",
		}, nil},
		{"payments-migrate", "./services/payments/cmd/migrate", []string{
			"example.com/acme-payments/internal/platform/web",
			"example.com/acme-payments/services/payments/events",
		}, nil},
	}
	for _, b := range bins {
		outBin := filepath.Join(binDir, b.name)
		runInDir(t, dir, "go", "build", "-mod=readonly", "-o", outBin, b.pkg)
		modules := adoptiontest.Binary(t, outBin)
		modules.Reject(t, "github.com/nats-io/")
		if modules.Has("github.com/pressly/goose/v3") != (b.name == "payments-migrate") {
			t.Fatalf("unexpected Goose dependency in %s", b.name)
		}
		deps := adoptiontest.Paths(strings.Fields(runInDir(t, dir, "go", "list", "-mod=readonly", "-deps", b.pkg)))
		deps.Reject(t, "example.com/backend", "example.com/backend/", "github.com/nats-io/")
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

	var plan struct {
		Roles []string `json:"roles"`
		River bool     `json:"river"`
		Files []string `json:"files"`
	}
	planOut := strings.TrimSpace(runInDir(t, serviceDir, migrateBin, "--plan"))
	if err := json.Unmarshal([]byte(planOut), &plan); err != nil ||
		!slices.Equal(plan.Roles, []string{"app", "worker"}) ||
		!plan.River || !slices.Equal(plan.Files, []string{"00001_river.sql", "00002_payment_review.sql", "00003_settlement_mode.sql", "00004_local.sql"}) {
		t.Fatalf("unexpected standalone payments-migrate --plan output: %s (err=%v)", planOut, err)
	}

	for _, tc := range []struct {
		name   string
		binary string
		want   string
	}{
		{"api_missing_flag", apiBin, "configuration_invalid"},
		{"worker_missing_flag_at_changed_root", workerBin, "worker_config_invalid"},
	} {
		out, err := runCommandCleanPG(t, productDir, tc.binary)
		if err == nil || !strings.Contains(out, tc.want) {
			t.Fatalf("%s without -f got err=%v out=%q, want error containing %q", tc.name, err, out, tc.want)
		}
	}

	cluster := pgtest.StartFrom(t, productDir)
	cluster.Prepare(t, "payments", "app,worker")

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	payAdmin := connectAdmin(t, ctx, cluster.AdminDSN("payments"))

	migCfg := cluster.Config("payments_migrator")
	for _, want := range []string{"applied=4", "applied=0"} {
		out, migErr := runCommandCleanPG(t, serviceDir, migrateBin,
			"DATA_ADDRESS="+migCfg.Address,
			"DATA_PASSWORD_FILE="+migCfg.PasswordFile,
			"DATA_CA_FILE="+migCfg.CAFile,
		)
		if migErr != nil || strings.TrimSpace(out) != want {
			t.Fatalf("adopted payments-migrate got %q (err=%v), want %q", strings.TrimSpace(out), migErr, want)
		}
	}

	tenantID := uuid.NewV7().String()
	principalID := uuid.NewV7().String()
	reservationID := uuid.NewV7().String()
	orderID := uuid.NewV7().String()
	idemKey := uuid.NewV7().String()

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

	apiProc := probe.StartProcess(t, probe.ProcessConfig{
		Dir:       productDir,
		Env:       cleanPGEnv(os.Environ()),
		WaitDelay: 10 * time.Second,
	}, apiBin, "-f", apiCfgFile)

	baseURL := "http://" + apiAddr
	waitReadyProc(t, baseURL, apiProc)

	badStatus, _, _ := postPayment(t, baseURL, uuid.NewV7().String(), map[string]any{
		"reservation_id": uuid.NewV7().String(),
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
	workerCfgFile := filepath.Join(runtimeDir, "worker.yaml")
	check(t, os.WriteFile(workerCfgFile, []byte(fmt.Sprintf(`Postgres:
  Address: %s
  Database: %s
  User: %s
  PasswordFile: %s
  CAFile: %s
  MaxConns: 4
MaxWorkers: 2
`, workerPG.Address, workerPG.Database, workerPG.User, workerPG.PasswordFile, workerPG.CAFile)), 0o600))

	workerProc := probe.StartProcess(t, probe.ProcessConfig{
		Dir:       productDir,
		Env:       cleanPGEnv(os.Environ()),
		WaitDelay: 10 * time.Second,
	}, workerBin, "-f", workerCfgFile)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("worker logs:\n%s", workerProc.Output())
		}
	})

	awaitSQLOrDone(t, ctx, payAdmin, workerProc.Done(), workerProc.Wait, 20*time.Second, 50*time.Millisecond, `SELECT p.status = 'succeeded'
		AND p.payment_token IS NULL
		AND NOT EXISTS (SELECT FROM app.river_job WHERE queue='publish')
		AND EXISTS (SELECT 1 FROM app.payment_facts f WHERE f.payment_id = p.payment_id AND f.outcome = 'succeeded')
		FROM app.payments p WHERE p.payment_id = $1`, accepted.PaymentID)

	if workerErr := workerProc.Stop(); workerErr != nil {
		t.Fatalf("adopted payments-worker did not drain cleanly: %v\n%s", workerErr, workerProc.Output())
	}
	if apiErr := apiProc.Stop(); apiErr != nil {
		t.Fatalf("adopted payments-api did not drain cleanly: %v\n%s", apiErr, apiProc.Output())
	}
}

func cleanPGEnv(env []string) []string {
	return slices.DeleteFunc(slices.Clone(env), func(entry string) bool {
		return strings.HasPrefix(entry, "PG")
	})
}

func runCommandCleanPG(t *testing.T, dir, binary string, extraEnv ...string) (string, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), binary)
	cmd.Dir = dir
	cmd.Env = append(cleanPGEnv(os.Environ()), extraEnv...)
	out, err := cmd.CombinedOutput()
	return string(out), err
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
