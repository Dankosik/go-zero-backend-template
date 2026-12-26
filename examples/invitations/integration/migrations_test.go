//go:build integration

package integration_test

import (
	"bytes"
	"os"
	"testing"

	"example.com/backend/examples/invitations"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestInvitationHistory(t *testing.T) {
	t.Run("repeat", func(t *testing.T) {
		db := startDB(t)
		migrateInvitations(t, db.Cluster, invitations.Migrations(), 0)
	})
	for _, tc := range []struct {
		name, seed, intact, failure string
	}{
		{
			"release",
			"INSERT INTO app.invitation VALUES (gen_random_uuid(),'team','author',gen_random_uuid(),'alex@example.test')",
			"SELECT email='alex@example.test' AND to_regclass('app.invitations') IS NULL FROM app.invitation",
			"migration_failed",
		},
		{
			"authorization",
			"INSERT INTO app.invitations (team_id,id,created_by,email) VALUES (gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),'alex@example.test')",
			"SELECT email='alex@example.test' AND to_regclass('app.invitation') IS NULL FROM app.invitations",
			"migration_history",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := pgtest.Start(t)
			cluster.Prepare(t, "invitations", "app")
			old := "../../../tests/fixtures/authorization/services/invitations/migrations"
			count := 2
			if tc.name == "release" {
				old = t.TempDir()
				const name = "/00001_invitation.sql"
				data, err := os.ReadFile("../migrations" + name)
				check(t, err)
				check(t, os.WriteFile(old+name, data, 0o600))
				count = 1
			}
			migrateInvitations(t, cluster, migrate.Input{FS: os.DirFS(old)}, count)
			ctx := t.Context()
			admin := connectConn(t, cluster.AdminDSN("invitations"))
			if _, err := admin.Exec(ctx, tc.seed); err != nil {
				t.Fatal(err)
			}
			out, err := cluster.Migration(t, "..", "invitations").CombinedOutput()
			if err == nil || !bytes.Contains(out, []byte(tc.failure)) {
				t.Fatalf("expected %s", tc.failure)
			}
			var intact bool
			if err := admin.QueryRow(ctx, tc.intact).Scan(&intact); err != nil || !intact {
				t.Fatalf("legacy invitation did not survive refused upgrade: %v", err)
			}
		})
	}
}
