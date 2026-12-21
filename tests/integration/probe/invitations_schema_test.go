//go:build data

package probe_test

import (
	"testing"

	"github.com/google/uuid"
)

func denyInvitationLogin(t *testing.T, database string) {
	t.Helper()
	conn, err := login(t.Context(), database, "invitations_app")
	if conn != nil {
		conn.Close(t.Context())
		t.Fatalf("application connected to %s", database)
	}
	if code := sqlState(err); code != "42501" {
		t.Fatalf("expected CONNECT denial on %s, got %s", database, code)
	}
}

func TestInvitationConnectDenied(t *testing.T) {
	denyInvitationLogin(t, "invitations")
}

func TestInvitationRoles(t *testing.T) {
	ctx := t.Context()
	app, err := login(ctx, "invitations", "invitations_app")
	if err != nil {
		t.Fatalf("application login failed: %s", sqlState(err))
	}
	defer app.Close(ctx)
	assertSQL(t, app, `SELECT session_user = 'invitations_app' AND current_user = session_user
		AND current_database() = 'invitations' AND ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()`)

	const insert = `INSERT INTO app.invitation (id, tenant_id, principal_id, request_key, email)
		VALUES ($1, $2, $3, $4, $5)`
	const first = "7e3ecffc-b0af-4f4b-8e44-06c5ba683eaa"
	key := uuid.NewString()
	zero := uuid.Nil.String()
	const email = "reader@example.invalid"
	for _, row := range []struct{ field, id, tenant, principal, key, email string }{
		{"id", zero, "t1", "p1", key, email},
		{"tenant_id", first, "", "p1", key, email},
		{"principal_id", first, "t1", "", key, email},
		{"request_key", first, "t1", "p1", zero, email},
		{"email", first, "t1", "p1", key, ""},
	} {
		if _, err := app.Exec(ctx, insert, row.id, row.tenant, row.principal, row.key, row.email); sqlState(err) != "23514" {
			t.Fatalf("expected check violation for %s, got %s", row.field, sqlState(err))
		}
	}
	assertSQL(t, app, "SELECT NOT EXISTS (SELECT FROM app.invitation)")
	execSQL(t, app, insert, first, "t1", "p1", key, email)
	execSQL(t, app, insert, "e6aefb7b-4406-47cf-bcb8-8cb99c18b674", "t1", "p2", key, email)
	execSQL(t, app, insert, "c1beedd5-6be2-4c98-b23b-4c8fbb5ef82c", "t2", "p1", key, email)
	if _, err := app.Exec(ctx, insert, first, "t2", "p2", key, email); sqlState(err) != "23505" {
		t.Fatalf("expected duplicate ID rejection, got %s", sqlState(err))
	}
	if _, err := app.Exec(ctx, insert, "740dad52-ed0c-4440-8d81-5bc7342b2c1f", "t1", "p1", key, email); sqlState(err) != "23505" {
		t.Fatalf("expected duplicate scoped key rejection, got %s", sqlState(err))
	}
	assertSQL(t, app, `SELECT id = $1 AND email = 'reader@example.invalid' FROM app.invitation
		WHERE tenant_id = $2 AND principal_id = $3 AND id = $1`, first, "t1", "p1")
	assertSQL(t, app, "SELECT count(*) = 3 FROM app.invitation")

	for _, stmt := range []string{
		"CREATE TABLE app.extra (id int)",
		"ALTER TABLE app.invitation ADD COLUMN extra int",
		"CREATE TEMP TABLE extra (id int)",
		"SELECT request_key FROM app.invitation",
		"UPDATE app.invitation SET email = 'denied@example.invalid'",
		"DELETE FROM app.invitation",
		"TRUNCATE app.invitation",
		"SELECT version_id FROM migrations.goose_db_version",
		"SELECT version FROM migrations.release_file",
	} {
		if _, err := app.Exec(ctx, stmt); sqlState(err) != "42501" {
			t.Fatalf("expected permission denial for %s, got %s", stmt, sqlState(err))
		}
	}
	denyInvitationLogin(t, "neighbor")
}
