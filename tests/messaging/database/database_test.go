//go:build messaging

package database_test

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

const fixture = "../../adoption/testdata/messaging"

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("operation failed: %T, SQLSTATE %s", err, state(err))
	}
}

func state(err error) string {
	if e, ok := errors.AsType[*pgconn.PgError](err); ok {
		return e.Code
	}
	return ""
}

func connect(t *testing.T, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), dsn)
	check(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func sql(t *testing.T, c *pgx.Conn, statement string) {
	t.Helper()
	_, err := c.Exec(t.Context(), statement)
	check(t, err)
}

func assert(t *testing.T, c *pgx.Conn, statement string) {
	t.Helper()
	var ok bool
	check(t, c.QueryRow(t.Context(), statement).Scan(&ok))
	if !ok {
		t.Fatalf("failed assertion: %s", statement)
	}
}

func deny(t *testing.T, c *pgx.Conn, statement string) {
	t.Helper()
	if _, err := c.Exec(t.Context(), statement); state(err) != "42501" {
		t.Fatalf("expected insufficient privilege for %s, got %s", statement, state(err))
	}
}

func migration(t *testing.T, cmd *exec.Cmd, want string) {
	t.Helper()
	out, err := cmd.CombinedOutput()
	if (err == nil) != strings.HasPrefix(want, "applied=") || strings.TrimSpace(string(out)) != want {
		t.Fatalf("expected %s, got %q (%v)", want, out, err)
	}
}

func openPool(t *testing.T, c *pgtest.Cluster, login string) *pgxpool.Pool {
	t.Helper()
	cfg := c.Config(login)
	open := postgres.NewPool
	if strings.HasSuffix(login, "_worker") {
		open = postgres.NewWorkerPool
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := open(ctx, cfg.Database, cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	check(t, pool.Ping(ctx))
	return pool
}

func TestWorkerRoles(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "orders", "app")
	owner := connect(t, c.AdminDSN("orders"))
	sql(t, owner, "GRANT TEMP ON DATABASE orders TO orders_migrator")
	migration(t, c.Migration(t, fixture, "orders"), "postgres_target")
	sql(t, owner, "REVOKE TEMP ON DATABASE orders FROM orders_migrator")
	migration(t, c.Migration(t, fixture, "orders"), "migration_history")
	assert(t, owner, "SELECT to_regclass('migrations.release_file') IS NULL")
	sql(t, owner, "CREATE ROLE orders_worker LOGIN; GRANT USAGE ON SCHEMA app TO orders_worker; GRANT pg_monitor TO orders_worker")
	migration(t, c.Migration(t, fixture, "orders"), "migration_history")
	sql(t, owner, "REVOKE pg_monitor FROM orders_worker; GRANT USAGE ON SCHEMA migrations TO orders_worker")
	migration(t, c.Migration(t, fixture, "orders"), "migration_history")
	c.Provision(t, fixture, "audit", "worker")
	auditAdmin := connect(t, c.AdminDSN("audit"))
	sql(t, auditAdmin, "ALTER DEFAULT PRIVILEGES FOR ROLE audit_migrator GRANT EXECUTE ON ROUTINES TO PUBLIC")
	migration(t, c.Migration(t, fixture, "audit"), "migration_history")
	sql(t, auditAdmin, "ALTER DEFAULT PRIVILEGES FOR ROLE audit_migrator REVOKE EXECUTE ON ROUTINES FROM PUBLIC")
	migration(t, c.Migration(t, fixture, "audit"), "applied=0")
	audit := connect(t, c.DSN("audit_worker"))
	assert(t, audit, "SELECT session_user='audit_worker' AND to_regrole('audit_app') IS NULL")
	for _, statement := range []string{"CREATE TABLE app.extra(v int)", "CREATE TEMP TABLE extra(v int)", "SELECT * FROM migrations.release_file"} {
		deny(t, audit, statement)
	}
	cfg := c.Config("audit_worker")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := postgres.NewPool(ctx, "audit", cfg); !errors.Is(err, postgres.ErrConfig) {
		t.Fatal("worker login accepted as application")
	}
	cross := c.Config("orders_app")
	if _, err := postgres.NewWorkerPool(ctx, "orders", cross); !errors.Is(err, postgres.ErrConfig) {
		t.Fatal("application login accepted as worker")
	}
	if _, err := pgx.Connect(ctx, strings.Replace(c.DSN("audit_worker"), "/audit?", "/orders?", 1)); state(err) != "42501" {
		t.Fatal("worker able to connect across services")
	}
	openPool(t, c, "audit_worker")
	root := t.TempDir()
	path := root + "/services/processor"
	grants := strings.NewReplacer("__APP__", "processor_worker", "__OWNER__", "processor").Replace(string(read(t, "../../../dev/templates/river.sql")))
	write(t, path+"/migrations/00001_river.sql", grants)
	write(t, path+"/postgres.json", `{"roles":["worker"],"river":true}`)
	c.Provision(t, root, "processor", "worker")
	processor := connect(t, c.DSN("processor_worker"))
	assert(t, processor, "SELECT to_regrole('processor_app') IS NULL AND has_column_privilege('app.river_job','kind','UPDATE')")
}

type task struct{}

func (task) Kind() string { return "test_task" }

func TestIncompleteRelayRefusedBeforeStartup(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, fixture, "orders", "app,worker")
	pool := openPool(t, c, "orders_worker")
	for _, worker := range []*relay.Worker{
		{Authorize: func(context.Context, int64, outbox.PublishEventV1) error { return nil }},
		{Publish: func(context.Context, string, *nats.Msg) (*jetstream.PubAck, error) { return nil, nil }},
	} {
		registry := jobs.NewRegistry()
		jobs.Register(registry, outbox.Queue, 1, worker)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		err := jobs.Run(ctx, pool, registry)
		cancel()
		if !errors.Is(err, jobs.ErrRegistry) {
			t.Errorf("incomplete relay accepted at startup: %v", err)
		}
	}
}

func TestRiverPrivileges(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, fixture, "orders", "app,worker")
	api := openPool(t, c, "orders_app")
	workers := openPool(t, c, "orders_worker")
	client, err := river.NewClient(riverpgxv5.New(api), &river.Config{Schema: "app"})
	check(t, err)
	insert := func() error {
		return pgx.BeginFunc(t.Context(), api, func(tx pgx.Tx) error {
			_, err := client.InsertTx(t.Context(), tx, task{}, nil)
			return err
		})
	}
	check(t, insert())
	owner := connect(t, c.AdminDSN("orders"))
	for _, privilege := range []string{
		"USAGE ON SEQUENCE app.river_job_id_seq",
		"EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state)",
		"SELECT ON app.river_job",
		"UPDATE(kind) ON app.river_job",
	} {
		sql(t, owner, "REVOKE "+privilege+" FROM orders_app")
		want := "42501"
		if strings.HasPrefix(privilege, "EXECUTE") {
			want = "42P10"
		}
		if err := insert(); state(err) != want {
			t.Fatalf("expected denied enqueue after revoking %s, got %s", privilege, state(err))
		}
		sql(t, owner, "GRANT "+privilege+" TO orders_app")
		check(t, insert())
	}
	app := connect(t, c.DSN("orders_app"))
	for _, statement := range []string{
		"DELETE FROM app.river_job", "UPDATE app.river_job SET args='{}'", "UPDATE app.river_job SET state='scheduled'",
		"ALTER TABLE app.river_job ADD COLUMN extra int", "SELECT * FROM app.river_migration",
		"DELETE FROM app.river_queue", "SELECT * FROM migrations.goose_db_version",
	} {
		deny(t, app, statement)
	}
	worker := connect(t, c.DSN("orders_worker"))
	deny(t, worker, "UPDATE app.river_job SET args='{}'")
	deny(t, worker, "SELECT * FROM migrations.goose_db_version")
	deny(t, worker, "SELECT * FROM app.river_migration")
	assert(t, worker, "SELECT count(*)=5 AND bool_and(state='available') FROM app.river_job")
	assert(t, worker, "SELECT NOT has_table_privilege('app.river_job','MAINTAIN') AND to_regprocedure('app.river_job_notify()') IS NULL")
	deny(t, worker, "REINDEX TABLE app.river_job")
	maintenance, err := river.NewClient(riverpgxv5.New(workers), &river.Config{Schema: "app", ReindexerIndexNames: []string{}})
	check(t, err)
	check(t, pgx.BeginFunc(t.Context(), workers, func(tx pgx.Tx) error {
		_, err := maintenance.JobCancelTx(t.Context(), tx, 1)
		return err
	}))
	assert(t, app, "SELECT state='cancelled' FROM app.river_job WHERE id=1")
	check(t, pgx.BeginFunc(t.Context(), workers, func(tx pgx.Tx) error {
		_, err := maintenance.JobRetryTx(t.Context(), tx, 1)
		return err
	}))
	assert(t, app, "SELECT state='available' FROM app.river_job WHERE id=1")
}
