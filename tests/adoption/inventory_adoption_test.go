//go:build integration

package adoption_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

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
	for _, pkg := range []string{"endpoint", "idempotency", "regfile", "runtime", "secretfile", "strictyaml", "tlsroots", "postgres", "web"} {
		check(t, os.CopyFS(filepath.Join(dir, "internal", "platform", pkg), os.DirFS(filepath.Join(root, "internal", "platform", pkg))))
	}
	dst := filepath.Join(dir, inventoryProductApp)
	src := filepath.Join(root, "examples", "inventory")
	for _, file := range []string{"migrations.go", "verify.sql"} {
		write(t, filepath.Join(dst, file), read(t, filepath.Join(src, file)))
	}
	for _, sub := range []string{"cmd", "internal", "migrations"} {
		check(t, os.CopyFS(filepath.Join(dst, sub), os.DirFS(filepath.Join(src, sub))))
	}
	rewriteProduct(t, dir, pathRewrite{
		old: "example.com/backend/examples/inventory",
		new: "example.org/acme/" + inventoryProductApp,
	})

	run(t, dir, "go", "mod", "tidy")
	adoptiontest.Product(t, dir, "github.com/riverqueue/", "github.com/nats-io/", "golang.org/x/oauth2")
	run(t, dir, "go", "mod", "verify")

	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + inventoryProductApp + "/internal/stock", Test: "TestValidReasonRejectsTimeoutAndWrongOutcome"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + inventoryProductApp + "/internal/stock", Test: "TestStoreFailsClosedOnZeroValueAndInvalidInputs"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + inventoryProductApp + "/internal/handler", Test: "TestHandlersRejectUnauthorizedAndBadKeysBeforeBodyRead"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + inventoryProductApp + "/internal/handler", Test: "TestHandlersValidateStrictInputAndRejectTimeoutRelease"},
	)

	runtimeDeps := adoptiontest.Paths(strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps",
		"./"+inventoryProductApp+"/internal/stock", "./"+inventoryProductApp+"/internal/handler")))
	runtimeDeps.Reject(t,
		"github.com/pressly/goose/v3", "github.com/pressly/goose/v3/",
		"github.com/riverqueue/",
		"github.com/nats-io/",
		"golang.org/x/oauth2", "golang.org/x/oauth2/",
		"example.com/backend", "example.com/backend/",
	)

	verifyAdoptedCommands(t, dir, bin, []adoptedCommandSpec{
		{
			name:       "inventory-migrate",
			pkg:        "./" + inventoryProductApp + "/cmd/migrate",
			reqMods:    []string{"github.com/pressly/goose/v3"},
			forbidMods: []string{"github.com/riverqueue/"},
		},
	})
	migrateBin := filepath.Join(bin, "inventory-migrate")

	serviceDir := filepath.Join(dir, inventoryProductApp)
	assertMigrationPlan(t, serviceDir, migrateBin, []string{"app"}, false)

	cluster := pgtest.StartFrom(t, dir)
	cluster.Prepare(t, "inventory", "app")
	migCfg := cluster.Config("inventory_migrator")

	runAdoptedMigrate(t, migrateBin, serviceDir, migCfg, "applied=1")
	runAdoptedMigrate(t, migrateBin, serviceDir, migCfg, "applied=0")

	admin, err := pgx.Connect(t.Context(), cluster.AdminDSN("inventory"))
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = admin.Close(cleanCtx)
	})
	_, err = admin.Exec(t.Context(), "REVOKE SELECT (sku) ON app.stock_item FROM inventory_app")
	check(t, err)
	runAdoptedMigrate(t, migrateBin, serviceDir, migCfg, "migration_postconditions")
	_, err = admin.Exec(t.Context(), "GRANT SELECT (sku) ON app.stock_item TO inventory_app")
	check(t, err)
	runAdoptedMigrate(t, migrateBin, serviceDir, migCfg, "applied=0")
}
