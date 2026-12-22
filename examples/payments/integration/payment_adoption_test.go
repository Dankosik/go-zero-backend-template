//go:build integration

package integration_test

import (
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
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
		"internal/platform/telemetry",
		"internal/platform/web",
	}
	for _, rel := range platformDirs {
		copyTreeForAdoption(t, filepath.Join(root, rel), filepath.Join(dir, rel), nil)
	}
	copyTreeForAdoption(t, filepath.Join(root, "examples/payments"), filepath.Join(dir, "services/payments"), map[string]bool{
		"integration": true,
	})

	goModBytes, err := os.ReadFile(filepath.Join(root, "go.mod"))
	check(t, err)
	goSumBytes, err := os.ReadFile(filepath.Join(root, "go.sum"))
	check(t, err)
	rewrittenMod := strings.Replace(string(goModBytes), "module example.com/backend", "module example.com/acme-payments", 1)
	check(t, os.WriteFile(filepath.Join(dir, "go.mod"), []byte(rewrittenMod), 0600))
	check(t, os.WriteFile(filepath.Join(dir, "go.sum"), goSumBytes, 0600))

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
			return os.WriteFile(path, []byte(updated), 0600)
		}
		return nil
	})
	check(t, err)

	runInDir(t, dir, "go", "mod", "tidy")
	modTextBytes, err := os.ReadFile(filepath.Join(dir, "go.mod"))
	check(t, err)
	modText := string(modTextBytes)
	for _, forbidden := range []string{"example.com/backend", "replace ", "github.com/nats-io/", "golang.org/x/oauth2"} {
		if strings.Contains(modText, forbidden) {
			t.Fatalf("standalone payments module pulled unexpected dependency %q", forbidden)
		}
	}
	runInDir(t, dir, "go", "mod", "verify")

	testOut := runInDir(t, dir, "go", "test", "-mod=readonly", "-race", "-count=1", "-v", "./services/payments/...")
	if strings.Contains(testOut, "--- SKIP:") {
		t.Fatalf("unexpected skipped test in standalone payments module:\n%s", testOut)
	}
	for _, wantPass := range []string{
		"--- PASS: TestSpecValidation",
		"--- PASS: TestReasonErrorsImplementJobReason",
		"--- PASS: TestWorkerValidation",
		"--- PASS: TestApprovalValidation",
		"--- PASS: TestLoadApprovalSecurityGuards",
		"--- PASS: TestMountedPaymentValidationGuards",
		"--- PASS: TestConfigRejectsTimeoutBelowWriteReserve",
	} {
		if !strings.Contains(testOut, wantPass) {
			t.Fatalf("missing expected standalone test pass %q:\n%s", wantPass, testOut)
		}
	}

	bins := []struct {
		name          string
		pkg           string
		forbidden     []string
		forbiddenDeps []string
	}{
		{
			name: "payments-api",
			pkg:  "./services/payments/cmd/api",
			forbidden: []string{
				"example.com/backend",
				"services/payments/httpprovider",
				"services/payments/worker",
				"services/payments/recover",
				"services/payments/provider",
				"github.com/pressly/goose/v3",
				"github.com/nats-io/",
			},
			forbiddenDeps: []string{
				"example.com/acme-payments/internal/platform/jobs",
				"example.com/acme-payments/internal/platform/jobs/migrate",
			},
		},
		{
			name: "payments-worker",
			pkg:  "./services/payments/cmd/worker",
			forbidden: []string{
				"example.com/backend",
				"github.com/pressly/goose/v3",
				"github.com/nats-io/",
			},
		},
		{
			name: "payment-recover",
			pkg:  "./services/payments/cmd/payment-recover",
			forbidden: []string{
				"example.com/backend",
				"github.com/zeromicro/go-zero/core/proc",
				"github.com/pressly/goose/v3",
				"github.com/nats-io/",
			},
		},
		{
			name: "payments-migrate",
			pkg:  "./services/payments/cmd/migrate",
			forbidden: []string{
				"example.com/backend",
				"services/payments/httpprovider",
				"github.com/zeromicro/go-zero/rest",
				"github.com/nats-io/",
			},
		},
	}

	for _, b := range bins {
		outBin := filepath.Join(binDir, b.name)
		runInDir(t, dir, "go", "build", "-mod=readonly", "-o", outBin, b.pkg)
		depsOut := runInDir(t, dir, "go", "list", "-mod=readonly", "-f", "{{range .Deps}}{{.}}\n{{end}}", b.pkg)
		verOut := runInDir(t, dir, "go", "version", "-m", outBin)
		combined := depsOut + "\n" + verOut
		for _, bad := range b.forbidden {
			if strings.Contains(combined, bad) {
				t.Fatalf("standalone binary %s linked forbidden package/module %q", b.name, bad)
			}
		}
		depSet := make(map[string]bool)
		for line := range strings.SplitSeq(depsOut, "\n") {
			depSet[strings.TrimSpace(line)] = true
		}
		for _, exactBad := range b.forbiddenDeps {
			if depSet[exactBad] {
				t.Fatalf("standalone binary %s linked forbidden package %q", b.name, exactBad)
			}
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
			return os.MkdirAll(filepath.Join(dst, rel), 0750)
		}
		if strings.HasSuffix(d.Name(), "_test.go") && strings.Contains(src, "internal/platform") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dst, rel), data, 0600)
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
