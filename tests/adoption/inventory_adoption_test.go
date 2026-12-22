//go:build integration

package adoption_test

import (
	"bytes"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

const inventoryProductApp = "services/inventory"

func TestInventoryAdoption(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOENV", "off")
	t.Setenv("GOFLAGS", "")
	t.Setenv("GOTOOLCHAIN", "local")

	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	bin := t.TempDir()

	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	for _, pkg := range []string{"endpoint", "idempotency", "runtime", "postgres", "web"} {
		check(t, os.CopyFS(filepath.Join(dir, "internal/platform", pkg), os.DirFS(filepath.Join(root, "internal/platform", pkg))))
	}
	dst := filepath.Join(dir, inventoryProductApp)
	src := filepath.Join(root, "examples/inventory")
	write(t, filepath.Join(dst, "verify.sql"), read(t, filepath.Join(src, "verify.sql")))
	for _, sub := range []string{"cmd", "internal", "migrations"} {
		check(t, os.CopyFS(filepath.Join(dst, sub), os.DirFS(filepath.Join(src, sub))))
	}
	check(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		raw := read(t, path)
		if !bytes.Contains(raw, []byte("example.com/backend")) {
			return nil
		}
		out := bytes.ReplaceAll(raw, []byte("example.com/backend/examples/inventory"), []byte("example.org/acme/"+inventoryProductApp))
		out = bytes.ReplaceAll(out, []byte("example.com/backend"), []byte("example.org/acme"))
		write(t, path, out)
		return nil
	}))

	run(t, dir, "go", "mod", "tidy")
	modFile := string(read(t, filepath.Join(dir, "go.mod")))
	for _, forbidden := range []string{"example.com/backend", "replace ", "github.com/riverqueue/", "github.com/nats-io/", "golang.org/x/oauth2"} {
		if strings.Contains(modFile, forbidden) {
			t.Fatalf("inventory product pulled unexpected dependency %q", forbidden)
		}
	}
	run(t, dir, "go", "mod", "verify")

	testOut := run(t, dir, "go", "test", "-mod=readonly", "-race", "-count=1", "-v", "./...")
	if strings.Contains(testOut, "--- SKIP:") {
		t.Fatalf("unexpected skipped tests in inventory product:\n%s", testOut)
	}
	for _, required := range []string{
		"--- PASS: TestValidReasonRejectsTimeoutAndWrongOutcome (",
		"--- PASS: TestStoreFailsClosedOnZeroValueAndInvalidInputs (",
		"--- PASS: TestHandlersRejectUnauthorizedAndBadKeysBeforeBodyRead (",
		"--- PASS: TestHandlersValidateStrictInputAndRejectTimeoutRelease (",
	} {
		if !strings.Contains(testOut, required) {
			t.Fatalf("missing expected test pass %q in inventory product", required)
		}
	}

	runtimeDeps := run(t, dir, "go", "list", "-deps", "./"+inventoryProductApp+"/internal/stock", "./"+inventoryProductApp+"/internal/handler")
	for _, forbidden := range []string{"github.com/pressly/goose/v3", "github.com/riverqueue/", "github.com/nats-io/", "golang.org/x/oauth2", "example.com/backend"} {
		if strings.Contains(runtimeDeps, forbidden) {
			t.Fatalf("inventory runtime packages pulled forbidden dependency %q", forbidden)
		}
	}

	migrateBin := filepath.Join(bin, "inventory-migrate")
	run(t, dir, "go", "build", "-mod=readonly", "-o", migrateBin, "./"+inventoryProductApp+"/cmd/migrate")
	migrateInfo := run(t, dir, "go", "version", "-m", migrateBin)
	if !strings.Contains(migrateInfo, "github.com/pressly/goose/v3") || strings.Contains(migrateInfo, "github.com/riverqueue/") {
		t.Fatalf("unexpected inventory migrator dependencies")
	}

	serviceDir := filepath.Join(dir, inventoryProductApp)
	plan := run(t, serviceDir, migrateBin, "--plan")
	if !strings.Contains(plan, "app") || strings.Contains(plan, "worker") {
		t.Fatalf("unexpected inventory migration plan: %s", plan)
	}

	cluster := pgtest.Start(t)
	cluster.Prepare(t, "inventory", "app")
	migCfg := cluster.Config("inventory_migrator")

	runInventoryMigrate(t, migrateBin, serviceDir, migCfg, "applied=1")
	runInventoryMigrate(t, migrateBin, serviceDir, migCfg, "applied=0")

	verifyPath := filepath.Join(serviceDir, "verify.sql")
	origVerify := read(t, verifyPath)
	write(t, verifyPath, []byte("SELECT false;"))
	runInventoryMigrate(t, migrateBin, serviceDir, migCfg, "migration_postconditions")
	write(t, verifyPath, origVerify)
	runInventoryMigrate(t, migrateBin, serviceDir, migCfg, "applied=0")
}

func runInventoryMigrate(t *testing.T, binary, workdir string, cfg postgres.Config, expect string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), binary)
	cmd.Dir = workdir
	cmd.Env = append(cleanPGEnv(os.Environ()),
		"DATA_ADDRESS="+cfg.Address,
		"DATA_PASSWORD_FILE="+cfg.PasswordFile,
		"DATA_CA_FILE="+cfg.CAFile,
	)
	out, err := cmd.CombinedOutput()
	got := strings.TrimSpace(string(out))
	wantErr := !strings.HasPrefix(expect, "applied=")
	if (err != nil) != wantErr || got != expect {
		t.Fatalf("inventory migrate got %q (err=%v), want %q", got, err, expect)
	}
}
