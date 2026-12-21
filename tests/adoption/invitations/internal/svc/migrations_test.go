//go:build messaging

package svc_test

import (
	"bytes"
	"os"
	"testing"

	"example.com/backend/tests/adoption/invitations/internal/invitationtest"
	"example.com/backend/tests/fixtures/pgtest"

	"github.com/jackc/pgx/v5"
)

func TestInvitationHistory(t *testing.T) {
	for _, tc := range []struct {
		name, seed, intact, failure string
	}{
		{"release",
			"INSERT INTO app.invitation VALUES (gen_random_uuid(),'team','author',gen_random_uuid(),'alex@example.test')",
			"SELECT email='alex@example.test' AND to_regclass('app.invitations') IS NULL FROM app.invitation",
			"migration_failed"},
		{"authorization",
			"INSERT INTO app.invitations (team_id,id,created_by,email) VALUES (gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),'alex@example.test')",
			"SELECT email='alex@example.test' AND to_regclass('app.invitation') IS NULL FROM app.invitations",
			"migration_history"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := pgtest.Start(t)
			old := "../../../testdata/authorization"
			if tc.name == "release" {
				old = invitationtest.Release(t)
				if err := os.Remove(old + "/services/invitations/migrations/00002_authorization.sql"); err != nil {
					t.Fatal(err)
				}
			}
			cluster.Provision(t, old, "invitations", "app")
			ctx := t.Context()
			admin, err := pgx.Connect(ctx, cluster.AdminDSN("invitations"))
			if err != nil {
				t.Fatal(err)
			}
			defer admin.Close(ctx)
			if _, err := admin.Exec(ctx, tc.seed); err != nil {
				t.Fatal(err)
			}
			out, err := cluster.Migration(t, invitationtest.Release(t), "invitations").CombinedOutput()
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
