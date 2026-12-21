//go:build messaging

package invitationtest

import (
	"context"
	"os"
	"strings"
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

func Start(t *testing.T) *DB {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../../../testdata/authorization", "invitations", "app")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, cluster.AdminDSN("invitations"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	receipt, err := os.ReadFile("../../../../../internal/platform/idempotency/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, strings.ReplaceAll(string(receipt), "__OWNER__", "invitations")); err != nil {
		t.Fatal(err)
	}
	app, err := postgres.NewPool(ctx, "invitations", cluster.Config("invitations_app"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(app.Close)
	return &DB{Cluster: cluster, App: app, Admin: admin}
}
