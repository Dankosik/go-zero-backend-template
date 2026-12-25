//go:build integration

package probe_test

import (
	"context"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
)

func denyInvitationLogin(t *testing.T, database string) {
	t.Helper()
	conn, err := login(t.Context(), database, "invitations_app")
	if conn != nil {
		conn.Close(t.Context())
		t.Fatalf("application connected to %s", database)
	}
	if code := sqlState(err); code != pgerrcode.InsufficientPrivilege {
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
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = app.Close(cleanCtx)
	}()
	assertSQL(t, app, `SELECT session_user = 'invitations_app' AND current_user = session_user
		AND current_database() = 'invitations' AND ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()`)

	const insert = `INSERT INTO app.invitations (id, team_id, created_by, email) VALUES ($1, $2, $3, $4)`
	const first = "7e3ecffc-b0af-4f4b-8e44-06c5ba683eaa"
	zero := uuid.Nil().String()
	const email = "reader@example.invalid"
	for _, row := range []struct{ field, id, team, author, email string }{
		{"id", zero, team, author, email},
		{"team_id", first, zero, author, email},
		{"created_by", first, team, zero, email},
		{"email", first, team, author, ""},
	} {
		if _, err := app.Exec(ctx, insert, row.id, row.team, row.author, row.email); sqlState(err) != pgerrcode.CheckViolation {
			t.Fatalf("expected check violation for %s, got %s", row.field, sqlState(err))
		}
	}
	assertSQL(t, app, "SELECT NOT EXISTS (SELECT FROM app.invitations)")
	execSQL(t, app, insert, first, team, author, email)
	if _, err := app.Exec(ctx, insert, first, uuid.New().String(), uuid.New().String(), email); sqlState(err) != pgerrcode.UniqueViolation {
		t.Fatalf("expected duplicate ID rejection, got %s", sqlState(err))
	}
	assertSQL(t, app, `SELECT email=$1 AND NOT access_revoked FROM app.invitations
		WHERE team_id=$2 AND created_by=$3 AND id=$4`, email, team, author, first)
	const save = `INSERT INTO app.request_receipt (tenant_id, principal_id, operation, idempotency_key,
		comparison_version, intent, response_version, http_status, response)
		VALUES ($1,$2,$3,$4,1,'"reader@example.invalid"',1,201,'{"id":"7e3ecffc-b0af-4f4b-8e44-06c5ba683eaa"}')`
	if _, err := app.Exec(ctx, save, team, author, "invitations.create", zero); sqlState(err) != pgerrcode.CheckViolation {
		t.Fatalf("expected zero operation key rejection, got %s", sqlState(err))
	}
	key := uuid.New().String()
	execSQL(t, app, save, team, author, "invitations.create", key)
	execSQL(t, app, save, uuid.New().String(), author, "invitations.create", key)
	execSQL(t, app, save, team, uuid.New().String(), "invitations.create", key)
	execSQL(t, app, save, team, author, "another", key)
	if _, err := app.Exec(ctx, save, team, author, "invitations.create", key); sqlState(err) != pgerrcode.UniqueViolation {
		t.Fatalf("expected duplicate scoped key rejection, got %s", sqlState(err))
	}
	assertSQL(t, app, "SELECT count(*) = 4 FROM app.request_receipt")

	for _, stmt := range []string{
		"CREATE TABLE app.extra (id int)",
		"ALTER TABLE app.invitations ADD COLUMN extra int",
		"CREATE TEMP TABLE extra (id int)",
		"SELECT request_key FROM app.invitation",
		"INSERT INTO app.invitation DEFAULT VALUES",
		"INSERT INTO app.invitations(access_revoked) VALUES(false)",
		"UPDATE app.invitations SET email = 'denied@example.invalid'",
		"DELETE FROM app.invitations",
		"TRUNCATE app.invitations",
		"UPDATE app.request_receipt SET response = '{}'",
		"DELETE FROM app.request_receipt",
		"TRUNCATE app.request_receipt",
		"UPDATE app.team_members SET can_invite = true",
		"INSERT INTO app.invitation_accounts DEFAULT VALUES",
		"SELECT version_id FROM migrations.goose_db_version",
		"SELECT version FROM migrations.applied_checksums",
	} {
		if _, err := app.Exec(ctx, stmt); sqlState(err) != pgerrcode.InsufficientPrivilege {
			t.Fatalf("expected permission denial for %s, got %s", stmt, sqlState(err))
		}
	}
	denyInvitationLogin(t, "neighbor")
}
