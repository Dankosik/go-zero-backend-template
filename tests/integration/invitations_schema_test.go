//go:build data

package integration_test

import "testing"

func (i *invitations) schema(t *testing.T) {
	if !t.Run("provision", func(t *testing.T) {
		i.probe(t, "TestInvitationConnectDenied")
		i.psql(t, "invitations", "GRANT TEMP ON DATABASE invitations TO invitations_migrator;")
		i.migration(t, true, "postgres_target")
		if i.psql(t, "invitations", `SELECT datdba = 'postgres'::regrole
			AND (SELECT count(*) = 2 AND bool_and(nspowner = 'postgres'::regrole)
				FROM pg_namespace WHERE nspname IN ('app', 'migrations'))
			AND NOT EXISTS (SELECT FROM pg_class WHERE relnamespace IN ('app'::regnamespace, 'migrations'::regnamespace))
			FROM pg_database WHERE datname = current_database();`) != "t" {
			t.Fatal("expected operator-owned database and empty schemas after migration refusal")
		}
		i.psql(t, "invitations", "REVOKE TEMP ON DATABASE invitations FROM invitations_migrator;")
		i.migration(t, true, "applied=1")
		i.migration(t, true, "applied=0")
	}) {
		return
	}

	for _, drift := range []struct{ name, change, restore string }{
		{"missingInsert", "REVOKE INSERT (principal_id) ON app.invitation FROM invitations_app",
			"GRANT INSERT (principal_id) ON app.invitation TO invitations_app"},
		{"missingSelect", "REVOKE SELECT (tenant_id) ON app.invitation FROM invitations_app",
			"GRANT SELECT (tenant_id) ON app.invitation TO invitations_app"},
		{"extraSelect", "GRANT SELECT (request_key) ON app.invitation TO invitations_app",
			"REVOKE SELECT (request_key) ON app.invitation FROM invitations_app"},
		{"tableGrant", "GRANT INSERT ON app.invitation TO invitations_app",
			`REVOKE INSERT ON app.invitation FROM invitations_app;
			 GRANT INSERT (id, tenant_id, principal_id, request_key, email) ON app.invitation TO invitations_app`},
		{"globalKey", "SET ROLE invitations_migrator; CREATE UNIQUE INDEX invitation_global_key ON app.invitation (request_key)",
			"DROP INDEX app.invitation_global_key"},
		{"scopedKey", `ALTER TABLE app.invitation DROP CONSTRAINT invitation_tenant_id_principal_id_request_key_key,
			ADD UNIQUE (tenant_id, request_key)`,
			`ALTER TABLE app.invitation DROP CONSTRAINT invitation_tenant_id_request_key_key,
			ADD UNIQUE (tenant_id, principal_id, request_key)`},
		{"columnType", "ALTER TABLE app.invitation ALTER COLUMN email TYPE varchar",
			"ALTER TABLE app.invitation ALTER COLUMN email TYPE text"},
		{"missingCheck", "ALTER TABLE app.invitation DROP CONSTRAINT invitation_request_key_check",
			"ALTER TABLE app.invitation ADD CHECK (request_key <> '00000000-0000-0000-0000-000000000000')"},
		{"weakCheck", `ALTER TABLE app.invitation DROP CONSTRAINT invitation_email_check,
			ADD CONSTRAINT invitation_email_check CHECK (length(email) >= 0)`,
			`ALTER TABLE app.invitation DROP CONSTRAINT invitation_email_check,
			ADD CHECK (email <> '')`},
	} {
		if !t.Run(drift.name, func(t *testing.T) {
			i.psql(t, "invitations", drift.change+";")
			if drift.name == "missingInsert" {
				i.migration(t, false, "applied=0")
			}
			i.migration(t, true, "migration_postconditions")
			i.psql(t, "invitations", drift.restore+";")
			i.migration(t, true, "applied=0")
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
		i.psql(t, "invitations", "TRUNCATE app.invitation;")
	})
}
