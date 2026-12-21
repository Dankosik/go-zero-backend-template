//go:build integration

package integration_test

import (
	"context"
	"os"
	"testing"
	"time"

	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"

	"github.com/jackc/pgx/v5/pgxpool"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type testDB struct {
	Cluster    *pgtest.Cluster
	App, Admin *pgxpool.Pool
}

func migrateInvitations(t *testing.T, cluster *pgtest.Cluster, dir, verify string, want int) {
	t.Helper()
	applied, err := migrate.Run(t.Context(), migrate.Options{
		Owner: "invitations", Roles: []string{"app"}, Dir: dir,
		VerifyFile: verify, Config: cluster.Config("invitations_migrator"),
	})
	check(t, err)
	if applied != want {
		t.Fatalf("applied %d migrations, want %d", applied, want)
	}
}

func startDB(t *testing.T) *testDB {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "invitations", "app")
	migrateInvitations(t, cluster, "../migrations", "../verify.sql", 2)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, cluster.AdminDSN("invitations"))
	check(t, err)
	t.Cleanup(admin.Close)
	app, err := postgres.NewPool(ctx, "invitations", cluster.Config("invitations_app"))
	check(t, err)
	t.Cleanup(app.Close)
	return &testDB{Cluster: cluster, App: app, Admin: admin}
}

func provisionDelivery(t *testing.T, cluster *pgtest.Cluster, variant string) {
	t.Helper()
	dir := t.TempDir()
	check(t, os.CopyFS(dir, os.DirFS("../migrations")))
	check(t, os.CopyFS(dir, os.DirFS(variant+"/migrations")))
	cluster.Prepare(t, "invitations", "app,worker")
	_, err := migrate.Run(t.Context(), migrate.Options{
		Owner: "invitations", Roles: []string{"app", "worker"}, River: jobsmigrate.River{},
		Dir: dir, VerifyFile: variant + "/verify.sql", Config: cluster.Config("invitations_migrator"),
	})
	check(t, err)
}
