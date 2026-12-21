//go:build messaging

package invitationtest

import (
	"context"
	"os"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"

	"github.com/jackc/pgx/v5/pgxpool"
)

type DB struct {
	Cluster    *pgtest.Cluster
	App, Admin *pgxpool.Pool
}

func Release(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	if err := os.CopyFS(root+"/services/invitations/migrations", os.DirFS("../../migrations")); err != nil {
		t.Fatal(err)
	}
	return root
}

func Start(t *testing.T) *DB {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Provision(t, Release(t), "invitations", "app")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, cluster.AdminDSN("invitations"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	verify, err := os.ReadFile("../../verify.sql")
	if err != nil {
		t.Fatal(err)
	}
	var ok bool
	if err := admin.QueryRow(ctx, string(verify)).Scan(&ok); err != nil || !ok {
		t.Fatalf("release check failed: %v", err)
	}
	app, err := postgres.NewPool(ctx, "invitations", cluster.Config("invitations_app"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(app.Close)
	return &DB{Cluster: cluster, App: app, Admin: admin}
}
