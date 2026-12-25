//go:build integration

package adoption_test

import "testing"

func (i *invitations) schema(t *testing.T) {
	if !t.Run("provision", func(t *testing.T) {
		i.probe(t, "TestInvitationConnectDenied")
		i.psql(t, "invitations", "GRANT TEMP ON DATABASE invitations TO invitations_migrator;")
		i.migrate(t, "invitations", "postgres_target")
		if i.psql(t, "invitations", `SELECT datdba = 'postgres'::regrole
			AND (SELECT count(*) = 2 AND bool_and(nspowner = 'postgres'::regrole)
				FROM pg_namespace WHERE nspname IN ('app', 'migrations'))
			AND NOT EXISTS (SELECT FROM pg_class WHERE relnamespace IN ('app'::regnamespace, 'migrations'::regnamespace))
			FROM pg_database WHERE datname = current_database();`) != "t" {
			t.Fatal("expected operator-owned database and empty schemas after migration refusal")
		}
		i.psql(t, "invitations", "REVOKE TEMP ON DATABASE invitations FROM invitations_migrator;")
		i.migrate(t, "invitations", "applied=2")
		i.migrate(t, "invitations", "applied=0")
	}) {
		return
	}

	t.Run("roles", func(t *testing.T) {
		if i.psql(t, "invitations", "SELECT has_database_privilege('invitations_app', current_database(), 'CONNECT');") != "f" {
			t.Fatal("release enabled application access before operator approval")
		}
		i.psql(t, "invitations", "GRANT CONNECT ON DATABASE invitations TO invitations_app;")
		i.probe(t, "TestInvitationRoles")
		i.psql(t, "invitations", "TRUNCATE app.invitations, app.request_receipt;")
		i.seedInvitations(t)
	})
}
