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

	for _, drift := range []struct{ name, change, restore string }{
		{
			"missingInsert", "REVOKE INSERT (created_by) ON app.invitations FROM invitations_app",
			"GRANT INSERT (created_by) ON app.invitations TO invitations_app",
		},
		{
			"missingSelect", "REVOKE SELECT (team_id) ON app.invitations FROM invitations_app",
			"GRANT SELECT (team_id) ON app.invitations TO invitations_app",
		},
		{
			"extraSelect", "GRANT SELECT (request_key) ON app.invitation TO invitations_app",
			"REVOKE SELECT (request_key) ON app.invitation FROM invitations_app",
		},
		{
			"tableGrant", "GRANT INSERT ON app.invitations TO invitations_app",
			`REVOKE INSERT ON app.invitations FROM invitations_app;
			 GRANT INSERT (id, team_id, created_by, email) ON app.invitations TO invitations_app`,
		},
		{
			"globalKey", "SET ROLE invitations_migrator; CREATE UNIQUE INDEX invitation_global_key ON app.request_receipt (idempotency_key)",
			"DROP INDEX app.invitation_global_key",
		},
		{
			"scopedKey", `ALTER TABLE app.request_receipt DROP CONSTRAINT request_receipt_pkey,
			ADD PRIMARY KEY (tenant_id, idempotency_key)`,
			`ALTER TABLE app.request_receipt DROP CONSTRAINT request_receipt_pkey,
			ADD PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)`,
		},
		{
			"columnType", "ALTER TABLE app.invitations ALTER COLUMN email TYPE varchar",
			"ALTER TABLE app.invitations ALTER COLUMN email TYPE text",
		},
		{
			"missingCheck", "ALTER TABLE app.invitations DROP CONSTRAINT invitations_id_check",
			"ALTER TABLE app.invitations ADD CHECK (id <> '00000000-0000-0000-0000-000000000000')",
		},
		{
			"weakCheck", `ALTER TABLE app.invitations DROP CONSTRAINT invitations_email_check,
			ADD CONSTRAINT invitations_email_check CHECK (length(email) >= 0)`,
			`ALTER TABLE app.invitations DROP CONSTRAINT invitations_email_check,
			ADD CHECK (email <> '')`,
		},
	} {
		if !t.Run(drift.name, func(t *testing.T) {
			i.psql(t, "invitations", drift.change+";")
			i.migrate(t, "invitations", "migration_postconditions")
			i.psql(t, "invitations", drift.restore+";")
			i.migrate(t, "invitations", "applied=0")
		}) {
			return
		}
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
