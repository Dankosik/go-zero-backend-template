//go:build integration

package database_test

import (
	"context"
	"errors"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

const fixture = "../../../examples/messaging"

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
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = conn.Close(cleanCtx)
	})
	return conn
}

func sql(t *testing.T, c *pgx.Conn, statement string) {
	t.Helper()
	_, err := c.Exec(t.Context(), statement)
	check(t, err)
}

func sqlCleanup(t *testing.T, c *pgx.Conn, statement string) {
	t.Helper()
	cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
	defer cancel()
	_, _ = c.Exec(cleanCtx, statement)
}

func assert(t *testing.T, c *pgx.Conn, statement string) {
	t.Helper()
	var ok bool
	check(t, c.QueryRow(t.Context(), statement).Scan(&ok))
	if !ok {
		t.Fatalf("failed assertion: %s", statement)
	}
}

func assertSQL(t *testing.T, ctx context.Context, c *pgx.Conn, query string, args ...any) {
	t.Helper()
	var ok bool
	check(t, c.QueryRow(ctx, query, args...).Scan(&ok))
	if !ok {
		t.Fatalf("failed assertion: %s", query)
	}
}

func platformSchema(t *testing.T, parts ...string) string {
	t.Helper()
	elems := append([]string{"..", "..", "..", "internal", "platform"}, parts...)
	return string(read(t, filepath.Join(elems...)))
}

func deny(t *testing.T, c *pgx.Conn, statement string) {
	t.Helper()
	if _, err := c.Exec(t.Context(), statement); state(err) != pgerrcode.InsufficientPrivilege {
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
	migration(t, c.Migration(t, fixture+"/orders", "orders"), "postgres_target")
	sql(t, owner, "REVOKE TEMP ON DATABASE orders FROM orders_migrator")
	migration(t, c.Migration(t, fixture+"/orders", "orders"), "migration_failed")
	assert(t, owner, "SELECT to_regclass('app.order_draft') IS NULL")
	c.Provision(t, fixture+"/audit", "audit", "worker")
	auditAdmin := connect(t, c.AdminDSN("audit"))
	sql(t, auditAdmin, "GRANT pg_monitor TO audit_worker")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	badPool, err := postgres.NewWorkerPool(ctx, "audit", c.Config("audit_worker"))
	check(t, err)
	if err := badPool.Ping(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("expected ErrTarget for worker with pg_monitor, got %v", err)
	}
	badPool.Close()
	sql(t, auditAdmin, "REVOKE pg_monitor FROM audit_worker; GRANT USAGE ON SCHEMA migrations TO audit_worker")
	badPool, err = postgres.NewWorkerPool(ctx, "audit", c.Config("audit_worker"))
	check(t, err)
	if err := badPool.Ping(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("expected ErrTarget for worker with migrations usage, got %v", err)
	}
	badPool.Close()
	sql(t, auditAdmin, "REVOKE USAGE ON SCHEMA migrations FROM audit_worker")
	migration(t, c.Migration(t, fixture+"/audit", "audit"), "applied=0")
	audit := connect(t, c.DSN("audit_worker"))
	assert(t, audit, "SELECT session_user='audit_worker' AND to_regrole('audit_app') IS NULL")
	for _, statement := range []string{"CREATE TABLE app.extra(v int)", "CREATE TEMP TABLE extra(v int)", "SELECT * FROM migrations.applied_checksums"} {
		deny(t, audit, statement)
	}
	cfg := c.Config("audit_worker")
	if _, err := postgres.NewPool(ctx, "audit", cfg); !errors.Is(err, postgres.ErrConfig) {
		t.Fatal("worker login accepted as application")
	}
	cross := c.Config("orders_app")
	if _, err := postgres.NewWorkerPool(ctx, "orders", cross); !errors.Is(err, postgres.ErrConfig) {
		t.Fatal("application login accepted as worker")
	}
	if _, err := pgx.Connect(ctx, strings.Replace(c.DSN("audit_worker"), "/audit?", "/orders?", 1)); state(err) != pgerrcode.InsufficientPrivilege {
		t.Fatal("worker able to connect across services")
	}
	openPool(t, c, "audit_worker")
	c.Provision(t, fixture+"/projection", "projection", "worker")
	projection := connect(t, c.DSN("projection_worker"))
	assert(t, projection, "SELECT to_regrole('projection_app') IS NULL AND has_column_privilege('app.river_job','kind','UPDATE')")
}

func TestWorkerTransactionRetryAfterRollback(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "orders", "worker")
	admin := connect(t, c.AdminDSN("orders"))
	sql(t, admin, "CREATE TABLE app.effects (id int PRIMARY KEY); GRANT INSERT ON app.effects TO orders_worker")
	cfg := c.Config("orders_worker")
	cfg.MaxConns = 1
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "orders", cfg)
	check(t, err)
	defer pool.Close()

	insert := func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO app.effects VALUES (1)")
		return err
	}
	rejected := errors.New("worker rejected effect")
	err = postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
		check(t, insert(tx))
		return rejected
	})
	if !errors.Is(err, rejected) {
		t.Fatalf("worker failure returned %v, want callback error", err)
	}
	attempt, stop := context.WithCancel(ctx)
	defer stop()
	err = postgres.Transact(attempt, pool, func(tx pgx.Tx) error {
		check(t, insert(tx))
		stop()
		return nil
	})
	if !errors.Is(err, postgres.ErrCommitAborted) || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled commit returned %v, want aborted and canceled", err)
	}
	check(t, postgres.Transact(ctx, pool, insert))
	assert(t, admin, "SELECT count(*) = 1 FROM app.effects WHERE id = 1")
}

func TestOperationSingleConnection(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "orders", "app")
	admin := connect(t, c.AdminDSN("orders"))
	sql(t, admin, "CREATE TABLE app.effects (id int PRIMARY KEY); GRANT SELECT, INSERT ON app.effects TO orders_app")
	cfg := c.Config("orders_app")
	cfg.MaxConns = 1
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	pool, err := postgres.NewPool(ctx, "orders", cfg)
	check(t, err)
	defer pool.Close()
	db := postgres.Operation{Pool: pool, AcquireTimeout: time.Second, CommitReserve: time.Second}
	lookup := func(work context.Context, conn *pgx.Conn) (int, bool, error) {
		var id int
		err := conn.QueryRow(work, "SELECT id FROM app.effects WHERE id = 1").Scan(&id)
		return id, err == nil, err
	}
	insert := func(id int, changed bool, failure error, cancel context.CancelFunc) func(context.Context, pgx.Tx) (int, bool, error) {
		return func(work context.Context, tx pgx.Tx) (int, bool, error) {
			_, err := tx.Exec(work, "INSERT INTO app.effects VALUES ($1)", id)
			check(t, err)
			if cancel != nil {
				cancel()
			}
			return id, changed, failure
		}
	}
	rejected := errors.New("effect rejected")
	attempt, cancel := context.WithCancel(ctx)
	defer cancel()
	for _, step := range []struct {
		name   string
		ctx    context.Context
		lookup func(context.Context, *pgx.Conn) (int, bool, error)
		save   func(context.Context, pgx.Tx) (int, bool, error)
		want   int
		fail   error
	}{
		{"create", ctx, nil, insert(1, true, nil, nil), 1, nil},
		{"replay", ctx, lookup, nil, 1, nil},
		{"unchanged", ctx, nil, insert(2, false, nil, nil), 2, nil},
		{"error", ctx, nil, insert(2, true, rejected, nil), 0, rejected},
		{"cancel", attempt, nil, insert(2, true, nil, cancel), 0, context.Canceled},
		{"recover", ctx, nil, insert(2, true, nil, nil), 2, nil},
	} {
		before := pool.Stat().AcquireCount()
		got, err := db.Write(step.ctx, step.lookup, step.save)
		if got != step.want || !errors.Is(err, step.fail) {
			t.Fatalf("%s returned (%d, %v), want (%d, %v)", step.name, got, err, step.want, step.fail)
		}
		if stat := pool.Stat(); stat.AcquireCount() != before+1 || stat.AcquiredConns() != 0 {
			t.Fatalf("%s acquired %d connections and left %d checked out", step.name, stat.AcquireCount()-before, stat.AcquiredConns())
		}
	}
	assert(t, admin, "SELECT array_agg(id ORDER BY id) = ARRAY[1,2] FROM app.effects")
}

func TestPoolCheckTargetOnceAndTimeouts(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, fixture+"/orders", "orders", "app,worker")
	owner := connect(t, c.AdminDSN("orders"))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	cfg := c.Config("orders_app")
	cfg.MaxConns = 2
	cfg.LockTimeoutMillis = 120
	cfg.StatementTimeoutMillis = 340
	cfg.IdleInTxTimeoutMillis = 2500
	cfg.WriteLockTimeoutMillis = 820
	cfg.WriteStatementTimeoutMillis = 930

	pool, err := postgres.NewPool(ctx, "orders", cfg)
	check(t, err)
	t.Cleanup(pool.Close)

	conn1, err := pool.Acquire(ctx)
	check(t, err)
	defer conn1.Release()

	var pid1 int32
	var lockT, stmtT, idleT string
	check(t, conn1.QueryRow(ctx, `SELECT pg_backend_pid(),
		current_setting('lock_timeout'),
		current_setting('statement_timeout'),
		current_setting('idle_in_transaction_session_timeout')`).Scan(&pid1, &lockT, &stmtT, &idleT))
	if lockT != "120ms" || stmtT != "340ms" || idleT != "2500ms" {
		t.Fatalf("unexpected session timeouts: lock=%q stmt=%q idle=%q", lockT, stmtT, idleT)
	}

	sql(t, owner, "GRANT TEMP ON DATABASE orders TO orders_app")
	defer sqlCleanup(t, owner, "REVOKE TEMP ON DATABASE orders FROM orders_app")

	conn2, err := pool.Acquire(ctx)
	check(t, err)
	defer conn2.Release()
	var pid2 int32
	check(t, conn2.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid2))
	if pid2 == pid1 {
		t.Fatalf("expected second distinct backend connection while conn1 held, got same pid %d", pid1)
	}

	otherCfg := cfg
	otherCfg.WriteLockTimeoutMillis = 410
	otherCfg.WriteStatementTimeoutMillis = 510
	freshPool, err := postgres.NewPool(ctx, "orders", otherCfg)
	check(t, err)
	defer freshPool.Close()
	if err := freshPool.Ping(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("new pool with widened privilege got %v, want ErrTarget", err)
	}

	sql(t, owner, "REVOKE TEMP ON DATABASE orders FROM orders_app")
	check(t, freshPool.Ping(ctx))
	assertWriteTimeouts := func(t *testing.T, conn *pgxpool.Conn, obs postgres.Observer, wantLock, wantStmt string) {
		t.Helper()
		var lock, stmt, isolation string
		_, err := postgres.Write(ctx, conn, 250*time.Millisecond, obs,
			func(wctx context.Context, tx pgx.Tx) (struct{}, bool, error) {
				err := tx.QueryRow(wctx, `SELECT current_setting('lock_timeout'), current_setting('statement_timeout'),
					current_setting('transaction_isolation')`).Scan(&lock, &stmt, &isolation)
				return struct{}{}, true, err
			})
		check(t, err)
		if isolation != "read committed" {
			t.Fatalf("write isolation = %q, want read committed", isolation)
		}
		if lock != wantLock || stmt != wantStmt {
			t.Fatalf("write timeouts: lock=%q stmt=%q, want %s / %s", lock, stmt, wantLock, wantStmt)
		}
	}

	t.Run("second_connection_without_observer_pool", func(t *testing.T) {
		assertWriteTimeouts(t, conn2, postgres.Observer{}, "820ms", "930ms")
	})
	conn2.Release()
	t.Run("observer_uses_another_pool", func(t *testing.T) {
		conn, err := pool.Acquire(ctx)
		check(t, err)
		assertWriteTimeouts(t, conn, postgres.Observer{Pool: freshPool}, "820ms", "930ms")
	})
	t.Run("outside_platform_pool_uses_defaults", func(t *testing.T) {
		config, err := pgxpool.ParseConfig(c.DSN("orders_app"))
		check(t, err)
		config.MaxConns = 1
		config.ConnConfig.RuntimeParams["default_transaction_isolation"] = "repeatable read"
		config.ConnConfig.RuntimeParams["lock_timeout"] = "200ms"
		config.ConnConfig.RuntimeParams["statement_timeout"] = "2s"
		rawPool, err := pgxpool.NewWithConfig(ctx, config)
		check(t, err)
		defer rawPool.Close()
		conn, err := rawPool.Acquire(ctx)
		check(t, err)
		assertWriteTimeouts(t, conn, postgres.Observer{Pool: freshPool}, "650ms", "750ms")
		var restored bool
		check(t, rawPool.QueryRow(ctx, `SELECT current_setting('transaction_isolation') = 'repeatable read'
			AND current_setting('lock_timeout') = '200ms' AND current_setting('statement_timeout') = '2s'`).Scan(&restored))
		if !restored {
			t.Fatal("write settings leaked into the next operation")
		}
	})
	t.Run("closing_pool_keeps_timeout_on_borrowed_connection", func(t *testing.T) {
		closeCtx, cancel := context.WithCancel(ctx)
		cancel()
		if err := postgres.ClosePool(closeCtx, pool); !errors.Is(err, context.Canceled) {
			t.Fatalf("ClosePool with a borrowed connection = %v, want context.Canceled", err)
		}
		assertWriteTimeouts(t, conn1, postgres.Observer{Pool: pool, Message: "timeout_check"}, "820ms", "930ms")
	})
}

type task struct{}

func (task) Kind() string { return "test_task" }

func TestRiverPrivileges(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, fixture+"/orders", "orders", "app,worker")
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
		func() {
			sql(t, owner, "REVOKE "+privilege+" FROM orders_app")
			defer sqlCleanup(t, owner, "GRANT "+privilege+" TO orders_app")
			want := pgerrcode.InsufficientPrivilege
			if strings.HasPrefix(privilege, "EXECUTE") {
				want = pgerrcode.InvalidColumnReference
			}
			if err := insert(); state(err) != want {
				t.Fatalf("expected denied enqueue after revoking %s, got %s", privilege, state(err))
			}
		}()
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
