//go:build integration

package adoption_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/pgtest"
)

const inventoryProductApp = "services/inventory"

func TestInventoryAdoption(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	bin := t.TempDir()

	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	for _, pkg := range []string{"endpoint", "idempotency", "regfile", "runtime", "secretfile", "tlsroots", "postgres", "web"} {
		check(t, os.CopyFS(filepath.Join(dir, "internal", "platform", pkg), os.DirFS(filepath.Join(root, "internal", "platform", pkg))))
	}
	dst := filepath.Join(dir, inventoryProductApp)
	src := filepath.Join(root, "examples", "inventory")
	write(t, filepath.Join(dst, "verify.sql"), read(t, filepath.Join(src, "verify.sql")))
	for _, sub := range []string{"cmd", "internal", "migrations"} {
		check(t, os.CopyFS(filepath.Join(dst, sub), os.DirFS(filepath.Join(src, sub))))
	}
	rewriteProduct(t, dir, "example.com/backend/examples/inventory", "example.org/acme/"+inventoryProductApp)

	run(t, dir, "go", "mod", "tidy")
	adoptiontest.Product(t, dir, "github.com/riverqueue/", "github.com/nats-io/", "golang.org/x/oauth2")
	run(t, dir, "go", "mod", "verify")

	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + inventoryProductApp + "/internal/stock", Test: "TestValidReasonRejectsTimeoutAndWrongOutcome"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + inventoryProductApp + "/internal/stock", Test: "TestStoreFailsClosedOnZeroValueAndInvalidInputs"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + inventoryProductApp + "/internal/handler", Test: "TestHandlersRejectUnauthorizedAndBadKeysBeforeBodyRead"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + inventoryProductApp + "/internal/handler", Test: "TestHandlersValidateStrictInputAndRejectTimeoutRelease"},
	)

	runtimeDeps := run(t, dir, "go", "list", "-deps", "./"+inventoryProductApp+"/internal/stock", "./"+inventoryProductApp+"/internal/handler")
	for _, forbidden := range []string{"github.com/pressly/goose/v3", "github.com/riverqueue/", "github.com/nats-io/", "golang.org/x/oauth2", "example.com/backend"} {
		if strings.Contains(runtimeDeps, forbidden) {
			t.Fatalf("inventory runtime packages pulled forbidden dependency %q", forbidden)
		}
	}

	migrateBin := filepath.Join(bin, "inventory-migrate")
	run(t, dir, "go", "build", "-mod=readonly", "-o", migrateBin, "./"+inventoryProductApp+"/cmd/migrate")
	migrateInfo := adoptiontest.Binary(t, migrateBin)
	if !migrateInfo.Has("github.com/pressly/goose/v3") || migrateInfo.Has("github.com/riverqueue/") {
		t.Fatalf("unexpected inventory migrator dependencies")
	}

	serviceDir := filepath.Join(dir, inventoryProductApp)
	plan := run(t, serviceDir, migrateBin, "--plan")
	if !strings.Contains(plan, "app") || strings.Contains(plan, "worker") {
		t.Fatalf("unexpected inventory migration plan: %s", plan)
	}

	cluster := pgtest.StartFrom(t, dir)
	cluster.Prepare(t, "inventory", "app")
	migCfg := cluster.Config("inventory_migrator")

	runAdoptedMigrate(t, migrateBin, serviceDir, migCfg, "applied=1")
	runAdoptedMigrate(t, migrateBin, serviceDir, migCfg, "applied=0")

	verifyPath := filepath.Join(serviceDir, "verify.sql")
	origVerify := read(t, verifyPath)
	write(t, verifyPath, []byte("SELECT false;"))
	runAdoptedMigrate(t, migrateBin, serviceDir, migCfg, "migration_postconditions")
	write(t, verifyPath, origVerify)
	runAdoptedMigrate(t, migrateBin, serviceDir, migCfg, "applied=0")
}
