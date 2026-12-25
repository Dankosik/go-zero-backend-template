//go:build integration

package probe_test

import (
	"context"
	"crypto/x509"
	"errors"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

const trust = "/run/probe/ca.crt"

func login(ctx context.Context, db, user string) (*pgx.Conn, error) {
	password, err := os.ReadFile("/run/probe/" + user)
	if err != nil {
		return nil, err
	}
	cfg, err := pgx.ParseConfig("host=127.0.0.1 sslmode=verify-full sslrootcert=" + trust + " sslcertmode=disable require_auth=scram-sha-256")
	if err != nil {
		return nil, err
	}
	cfg.User = user
	cfg.Database = db
	cfg.Password = string(password)
	cfg.ConnectTimeout = time.Second
	return pgx.ConnectConfig(ctx, cfg)
}

func session(t *testing.T, user string) *pgx.Conn {
	t.Helper()
	db := "notes"
	if strings.HasPrefix(user, "neighbor_") {
		db = "neighbor"
	}
	c, err := login(t.Context(), db, user)
	if err != nil {
		t.Fatalf("expected authenticated login for %s: %T", user, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = c.Close(ctx)
	})
	addr, ok := c.PgConn().Conn().LocalAddr().(*net.TCPAddr)
	if !ok || !addr.IP.IsLoopback() {
		t.Fatal("non-local session")
	}
	assertSQL(t, c, "SELECT session_user::text=$1 AND current_user::text=$1 AND current_database()::text=$2 AND (SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid())", user, db)
	return c
}

func sqlState(err error) string {
	if e, ok := errors.AsType[*pgconn.PgError](err); ok {
		return e.Code
	}
	if err == nil {
		return "success"
	}
	return "client_error"
}

func execSQL(t *testing.T, c *pgx.Conn, sql string, args ...any) {
	t.Helper()
	if _, err := c.Exec(t.Context(), sql, args...); err != nil {
		t.Fatalf("expected successful statement: %s", sqlState(err))
	}
}

func execCleanupSQL(t *testing.T, c *pgx.Conn, sql string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
	defer cancel()
	_, _ = c.Exec(ctx, sql, args...)
}

func assertSQL(t *testing.T, c *pgx.Conn, sql string, args ...any) {
	t.Helper()
	var ok bool
	if err := c.QueryRow(t.Context(), sql, args...).Scan(&ok); err != nil || !ok {
		t.Fatalf("database assertion failed: %s", sqlState(err))
	}
}

func TestRoles(t *testing.T) {
	app := session(t, "notes_app")
	owner := session(t, "notes_migrator")
	assertSQL(t, owner, `SELECT array_agg(version_id ORDER BY id)=ARRAY[0,1,2]::bigint[] AND bool_and(is_applied) FROM migrations.goose_db_version`)
	assertSQL(t, app, `SELECT title='first' AND revision=1 FROM app.note WHERE space_id=1 AND id=1`)
	assertSQL(t, owner, `SELECT datdba='postgres'::regrole AND
		(SELECT count(*)=2 AND bool_and(nspowner='postgres'::regrole) FROM pg_namespace WHERE nspname IN ('app','migrations'))
		FROM pg_database WHERE datname=current_database()`)
	if _, err := owner.Exec(t.Context(), "INSERT INTO app.note(space_id,id,title) VALUES (1,1,'duplicate')"); sqlState(err) != pgerrcode.UniqueViolation {
		t.Fatal("duplicate key was not rejected by the note primary key")
	}
	assertSQL(t, owner, `SELECT bool_and(n.nspowner <> c.relowner AND c.relowner=current_user::regrole)
 FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid WHERE c.oid IN ('app.note'::regclass,'migrations.goose_db_version'::regclass)`)
	execSQL(t, owner, "CREATE TABLE app.future (id bigint GENERATED ALWAYS AS IDENTITY); CREATE FUNCTION app.future_value() RETURNS int LANGUAGE sql AS 'SELECT 42';")
	defer execCleanupSQL(t, owner, "DROP TABLE IF EXISTS app.future; DROP FUNCTION IF EXISTS app.future_value()")
	assertSQL(t, owner, "SELECT app.future_value()=42")
	execSQL(t, owner, "INSERT INTO app.future DEFAULT VALUES")
	assertSQL(t, owner, "SELECT id=1 FROM app.future")
	assertSQL(t, app, "SELECT NOT has_table_privilege('app.note','MAINTAIN') AND NOT has_schema_privilege('migrations','USAGE')")
	for _, stmt := range []string{
		"ALTER TABLE app.note ADD COLUMN extra int", "CREATE TABLE app.extra(i int)", "CREATE FUNCTION app.extra() RETURNS int LANGUAGE sql AS 'SELECT 1'",
		"SELECT version_id FROM migrations.goose_db_version", "DELETE FROM app.note", "TRUNCATE app.note",
		"INSERT INTO app.note(space_id,id,title) VALUES(3,3,'extra')", "UPDATE app.note SET space_id=space_id",
		"UPDATE app.edit SET title='other'", "DELETE FROM app.edit", "TRUNCATE app.edit",
		"SELECT id FROM app.future", "SELECT app.future_value()", "SELECT setval('app.future_id_seq',100)", "SELECT nextval('app.future_id_seq')",
	} {
		_, err := app.Exec(t.Context(), stmt)
		if sqlState(err) != pgerrcode.InsufficientPrivilege {
			t.Fatalf("expected application denial, got %s", sqlState(err))
		}
	}
	for _, user := range []string{"notes_app", "notes_migrator", "neighbor_app", "neighbor_migrator"} {
		c := session(t, user)
		for _, stmt := range []string{"CREATE TEMP TABLE extra(i int)", "CREATE SCHEMA extra", "CREATE TABLE public.extra(i int)"} {
			_, err := c.Exec(t.Context(), stmt)
			if sqlState(err) != pgerrcode.InsufficientPrivilege {
				t.Fatalf("expected DDL denial for %s, got %s", user, sqlState(err))
			}
		}
		other := "neighbor"
		if strings.HasPrefix(user, "neighbor_") {
			other = "notes"
		}
		if c, err := login(t.Context(), other, user); c != nil || sqlState(err) != pgerrcode.InsufficientPrivilege {
			t.Fatalf("expected cross-database denial for %s, got %s", user, sqlState(err))
		}
	}
	execSQL(t, owner, "DROP TABLE app.future; DROP FUNCTION app.future_value()")
}

func database(user string) postgres.Config {
	return postgres.Config{Address: "127.0.0.1:5432", User: user, Database: "notes", MaxConns: 1, PasswordFile: "/run/probe/" + user, CAFile: trust}
}

func connect(ctx context.Context, cfg postgres.Config) error {
	pool, err := postgres.NewPool(ctx, "notes", cfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	return pool.Ping(ctx)
}

func TestSessions(t *testing.T) {
	admin := session(t, "postgres")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg := database("notes_app")
	if err := connect(ctx, cfg); err != nil {
		t.Fatalf("application login failed: %T", err)
	}
	wrong := cfg
	wrong.Address = "127.0.0.2:5432"
	if _, ok := errors.AsType[x509.HostnameError](connect(ctx, wrong)); !ok {
		t.Fatal("wrong IP must fail SAN verification")
	}
	wrong = cfg
	wrong.CAFile = "/run/probe/other.crt"
	if _, ok := errors.AsType[x509.UnknownAuthorityError](connect(ctx, wrong)); !ok {
		t.Fatal("wrong CA must fail chain verification")
	}
	for _, change := range []struct{ name, apply, restore string }{
		{"path", "ALTER ROLE notes_app IN DATABASE notes SET search_path=public,app", "ALTER ROLE notes_app IN DATABASE notes SET search_path=app,pg_temp"},
		{"create", "GRANT CREATE ON SCHEMA app TO notes_app", "REVOKE CREATE ON SCHEMA app FROM notes_app"},
		{"journal", "GRANT USAGE ON SCHEMA migrations TO notes_app", "REVOKE USAGE ON SCHEMA migrations FROM notes_app"},
		{"membership", "GRANT pg_monitor TO notes_app", "REVOKE pg_monitor FROM notes_app"},
		{"read_only", "ALTER ROLE notes_app IN DATABASE notes SET default_transaction_read_only=on", "ALTER ROLE notes_app IN DATABASE notes RESET default_transaction_read_only"},
		{"ownership", "CREATE TABLE app.drift (id int); ALTER TABLE app.drift OWNER TO notes_app", "DROP TABLE IF EXISTS app.drift"},
	} {
		func() {
			execSQL(t, admin, change.apply)
			restored := false
			defer func() {
				if !restored {
					execCleanupSQL(t, admin, change.restore)
				}
			}()
			err := connect(ctx, cfg)
			execSQL(t, admin, change.restore)
			restored = true
			if !errors.Is(err, postgres.ErrTarget) {
				t.Errorf("expected rejected session for %s, got %T", change.name, err)
			}
			if err := connect(ctx, cfg); err != nil {
				t.Fatalf("repaired login failed: %T", err)
			}
		}()
	}
	db, err := postgres.NewMigrationPool(ctx, "notes", database("notes_migrator"))
	if err != nil {
		t.Fatal("expected migrator client")
	}
	defer db.Close()
	execSQL(t, admin, "GRANT TEMP ON DATABASE notes TO notes_migrator")
	tempRestored := false
	defer func() {
		if !tempRestored {
			execCleanupSQL(t, admin, "REVOKE TEMP ON DATABASE notes FROM notes_migrator")
		}
	}()
	if !errors.Is(db.Ping(ctx), postgres.ErrTarget) {
		t.Fatal("excessive migration privileges accepted")
	}
	pgtest.AwaitSQL(t, admin, time.Second, time.Millisecond,
		"SELECT count(*) = 0 FROM pg_stat_activity WHERE usename='notes_migrator'")
	execSQL(t, admin, "REVOKE TEMP ON DATABASE notes FROM notes_migrator")
	tempRestored = true
	var pid int
	if err := db.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatal("repaired migration login failed")
	}
	assertSQL(t, admin, "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE usename='notes_migrator' AND pid=$1)", pid)
	checkDNSLogin(t, ctx)
}

func checkDNSLogin(t *testing.T, ctx context.Context) {
	t.Helper()
	for _, tc := range []struct {
		role, other string
		open        func(context.Context, string, postgres.Config) (*pgxpool.Pool, error)
	}{
		{"notes_app", "notes_migrator", postgres.NewPool},
		{"notes_migrator", "notes_app", postgres.NewMigrationPool},
	} {
		dial := func(cfg postgres.Config) error {
			pool, err := tc.open(ctx, "notes", cfg)
			if err != nil {
				return err
			}
			defer pool.Close()
			var ok bool
			err = pool.QueryRow(ctx, `SELECT ssl AND current_database()='notes' AND session_user::text=$1 AND current_user::text=$1
				FROM pg_stat_ssl WHERE pid=pg_backend_pid()`, tc.role).Scan(&ok)
			if err == nil && !ok {
				t.Fatalf("unexpected TLS session or database identity for %s", tc.role)
			}
			return err
		}
		cfg := database(tc.role)
		cfg.Address = "postgres.test:5432"
		if err := dial(cfg); err != nil {
			t.Fatalf("%s DNS login failed: %T (%s)", tc.role, err, sqlState(err))
		}
		wrong := cfg
		wrong.Address = "other.test:5432"
		if err, ok := errors.AsType[x509.HostnameError](dial(wrong)); !ok || err.Host != "other.test" {
			t.Fatal("expected a DNS SAN mismatch at the same IP")
		}
		wrong = cfg
		wrong.PasswordFile = "/run/probe/" + tc.other
		if code := sqlState(dial(wrong)); code != pgerrcode.InvalidPassword {
			t.Fatalf("expected rejected credentials, got %s", code)
		}
		wrong = cfg
		wrong.User = tc.other
		if !errors.Is(dial(wrong), postgres.ErrConfig) {
			t.Fatal("expected wrong role to fail before dialing")
		}
	}
	t.Setenv("PGSSLMODE", "disable")
	if !errors.Is(connect(ctx, database("notes_app")), postgres.ErrConfig) {
		t.Fatal("expected ambient PG settings to fail before dialing")
	}
}
