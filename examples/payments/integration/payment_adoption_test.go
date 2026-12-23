//go:build integration

package integration_test

import (
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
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

	platformDirs := []string{
		"internal/platform/endpoint",
		"internal/platform/idempotency",
		"internal/platform/jobs",
		"internal/platform/postgres",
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

	goModBytes, err := os.ReadFile(filepath.Join(root, "go.mod"))
	check(t, err)
	goSumBytes, err := os.ReadFile(filepath.Join(root, "go.sum"))
	check(t, err)
	check(t, os.WriteFile(filepath.Join(dir, "go.mod"), goModBytes, 0o600))
	runInDir(t, dir, "go", "mod", "edit", "-module=example.com/acme-payments")
	check(t, os.WriteFile(filepath.Join(dir, "go.sum"), goSumBytes, 0o600))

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

	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./services/payments/..."},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/enqueue", Test: "TestSpecValidation"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/enqueue", Test: "TestReasonErrorsImplementJobReason"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/worker", Test: "TestWorkerValidation"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/recover", Test: "TestApprovalValidation"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/recover", Test: "TestLoadApprovalSecurityGuards"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/internal/app", Test: "TestMountedPaymentValidationGuards"},
		adoptiontest.RequiredTest{Package: "example.com/acme-payments/services/payments/internal/app", Test: "TestConfigRejectsTimeoutBelowWriteReserve"},
	)

	bins := []struct {
		name      string
		pkg       string
		forbidden []string
		exact     []string
	}{
		{"payments-api", "./services/payments/cmd/api", []string{
			"example.com/acme-payments/services/payments/httpprovider",
			"example.com/acme-payments/services/payments/worker",
			"example.com/acme-payments/services/payments/recover",
			"example.com/acme-payments/services/payments/provider",
		}, []string{
			"example.com/acme-payments/internal/platform/jobs",
			"example.com/acme-payments/internal/platform/jobs/migrate",
		}},
		{"payments-worker", "./services/payments/cmd/worker", nil, nil},
		{"payment-recover", "./services/payments/cmd/payment-recover", []string{"github.com/zeromicro/go-zero/core/proc"}, nil},
		{"payments-migrate", "./services/payments/cmd/migrate", []string{
			"example.com/acme-payments/services/payments/httpprovider",
			"github.com/zeromicro/go-zero/rest",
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
		if strings.HasSuffix(d.Name(), "_test.go") && strings.Contains(src, "internal/platform") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dst, rel), data, 0o600)
	})
	check(t, err)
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
