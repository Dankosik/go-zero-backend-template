//go:build integration

package database_test

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

const observeDDL = `CREATE TABLE public.observed(pid integer, command text);
CREATE TABLE public.barrier(needle text);
CREATE FUNCTION public.observe() RETURNS event_trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
 IF session_user = current_database() || '_migrator' THEN
  IF NOT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND pid=pg_backend_pid()
                 AND granted AND classid=0 AND objid=4097083626) THEN
    RAISE EXCEPTION 'executing session has no Goose lock';
  END IF;
  INSERT INTO public.observed VALUES(pg_backend_pid(), current_query());
  IF EXISTS (SELECT FROM public.barrier WHERE strpos(lower(current_query()), needle)>0) THEN
    PERFORM pg_sleep(4);
  END IF;
 END IF;
END; $$;
CREATE EVENT TRIGGER record_ddl ON ddl_command_start EXECUTE FUNCTION public.observe();`

func waitFor(t *testing.T, c *pgx.Conn, statement string) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	pending := errors.New("migration barrier not reached")
	pid, err := backoff.Retry(ctx, func() (int, error) {
		var pid int
		if err := c.QueryRow(ctx, statement).Scan(&pid); err != nil {
			return 0, backoff.Permanent(err)
		}
		if pid == 0 {
			return 0, pending
		}
		return pid, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("migration barrier not reached: %s (%v)", statement, err)
	}
	return pid
}

func read(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	check(t, err)
	return data
}

func write(t *testing.T, path, body string) {
	t.Helper()
	check(t, os.MkdirAll(filepath.Dir(path), 0o755))
	check(t, os.WriteFile(path, []byte(body), 0o644))
}

func hash(data []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(data)) }

func releaseBundle(t *testing.T, c *pgtest.Cluster, source, root, owner, rev, imageTag string) func() *exec.Cmd {
	t.Helper()
	cmd := c.MigrationFrom(t, source, root, owner)
	plan := exec.CommandContext(t.Context(), cmd.Path, "--plan")
	plan.Dir = root
	raw, err := plan.Output()
	check(t, err)
	var m map[string]any
	check(t, json.Unmarshal(raw, &m))

	entries, err := os.ReadDir(filepath.Join(root, "migrations"))
	check(t, err)
	var files []map[string]any
	for _, entry := range entries {
		verText, _, _ := strings.Cut(entry.Name(), "_")
		ver, err := strconv.Atoi(verText)
		check(t, err)
		files = append(files, map[string]any{
			"name":    entry.Name(),
			"version": ver,
			"sha256":  hash(read(t, filepath.Join(root, "migrations", entry.Name()))),
		})
	}
	image := hash([]byte(imageTag))
	m["owner"], m["target"], m["revision"], m["image"] = owner, owner+"/"+owner, rev, image
	m["binary"], m["check"], m["files"] = hash(read(t, cmd.Path)), hash(read(t, filepath.Join(root, "verify.sql"))), files
	data, err := json.Marshal(m)
	check(t, err)
	write(t, filepath.Join(root, "manifest.json"), string(data))
	return func() *exec.Cmd {
		runCmd := c.MigrationFrom(t, source, root, owner)
		runCmd.Args = append(runCmd.Args, "--release", rev, image, hash(data))
		return runCmd
	}
}

func ordersRelease(t *testing.T, c *pgtest.Cluster, root, rev string) func() *exec.Cmd {
	t.Helper()
	return releaseBundle(t, c, fixture+"/orders", root, "orders", rev, "orders-image-"+rev)
}

func startMigrationProc(t *testing.T, cmd *exec.Cmd) *probe.Process {
	t.Helper()
	return probe.StartProcess(t, probe.ProcessConfig{
		Dir: cmd.Dir,
		Env: cmd.Env,
	}, cmd.Path, cmd.Args[1:]...)
}

func TestRiverMigration(t *testing.T) {
	c := pgtest.Start(t)
	root := t.TempDir()

	write(t, root+"/migrations/00001_initial.sql", "-- +goose Up\nCREATE TABLE app.initial(id bigint PRIMARY KEY);\nGRANT SELECT ON app.initial TO orders_app;\n")
	write(t, root+"/migrations/00002_river.sql", string(read(t, fixture+"/orders/migrations/00002_river.sql")))
	write(t, root+"/verify.sql", "SELECT has_table_privilege('orders_app','app.initial','SELECT');")
	c.Prepare(t, "orders", "app,worker")
	run := ordersRelease(t, c, root, strings.Repeat("a", 40))
	admin := connect(t, c.AdminDSN("orders"))
	sql(t, admin, observeDDL)
	for _, step := range []struct {
		label, needle string
		version       int
	}{
		{"bootstrap", "create table migrations.release_file", -1},
		{"admitted", "river_migration(", 0},
		{"enum", "river_migration_old", 4},
		{"migration_line", "river_job_state_in_bitmask", 5},
		{"bitmask", "river_notification", 6},
		{"before_goose", "create table app.initial", 8},
	} {
		if !t.Run(step.label, func(t *testing.T) {
			sql(t, admin, "INSERT INTO public.barrier VALUES ('"+step.needle+"')")
			defer sqlCleanup(t, admin, "DELETE FROM public.barrier")
			proc := startMigrationProc(t, run())
			pid := waitFor(t, admin, `SELECT coalesce(max(pid),0) FROM pg_stat_activity WHERE usename='orders_migrator' AND wait_event='PgSleep'`)
			assert(t, admin, fmt.Sprintf("SELECT count(*)=1 AND bool_and(pid=%d) FROM pg_locks WHERE locktype='advisory' AND granted AND objid=4097083626", pid))
			if step.version == 4 {
				other := startMigrationProc(t, run())
				waitFor(t, admin, `SELECT coalesce(max(pid),0) FROM pg_stat_activity WHERE usename='orders_migrator' AND query LIKE '%pg_try_advisory_lock%' AND state='idle'`)
				assert(t, admin, "SELECT count(*)=1 FROM pg_locks WHERE locktype='advisory' AND granted AND objid=4097083626")
				check(t, other.Kill())
				if other.Wait() == nil {
					t.Fatal("competing release passed protected DDL")
				}
			}
			assert(t, admin, fmt.Sprintf("SELECT pg_terminate_backend(%d, 1000)", pid))
			if proc.Wait() == nil || !strings.Contains(proc.Output(), "migration_session") {
				t.Fatalf("lost backend unexpectedly continued: %s", proc.Output())
			}
			sql(t, admin, "DELETE FROM public.barrier")
			fresh := connect(t, c.AdminDSN("orders"))
			if step.version < 0 {
				assert(t, fresh, "SELECT to_regclass('migrations.goose_db_version') IS NULL AND to_regclass('migrations.release_file') IS NULL")
				return
			}
			assert(t, fresh, "SELECT count(*)=2 AND (SELECT max(version_id)=0 FROM migrations.goose_db_version) FROM migrations.release_file")
			if step.version == 0 {
				assert(t, fresh, "SELECT to_regclass('app.river_migration') IS NULL")
				original := read(t, root+"/manifest.json")
				changed := append(slices.Clone(original), '\n')
				write(t, root+"/manifest.json", string(changed))
				replacement := run()
				replacement.Args[len(replacement.Args)-1] = hash(changed)
				migration(t, replacement, "migration_history")
				write(t, root+"/manifest.json", string(original))
			} else {
				assert(t, fresh, fmt.Sprintf("SELECT array_agg(version ORDER BY version)=ARRAY(SELECT generate_series(1,%d)::bigint) FROM app.river_migration", step.version))
			}
			assert(t, fresh, "SELECT to_regclass('app.initial') IS NULL")
		}) {
			return
		}
	}
	migration(t, run(), "applied=2")
	migration(t, run(), "applied=0")
	assert(t, admin, "SELECT count(*)=8 AND bool_and(line='main') FROM app.river_migration")
	for _, change := range []struct{ apply, restore, expected string }{
		{"DELETE FROM app.river_migration WHERE version=4", "INSERT INTO app.river_migration(line,version) VALUES('main',4)", "migration_history"},
		{"DELETE FROM app.river_migration WHERE version=8", "INSERT INTO app.river_migration(line,version) VALUES('main',8)", "migration_history"},
		{"INSERT INTO app.river_migration(line,version) VALUES('other',9)", "DELETE FROM app.river_migration WHERE line='other'", "migration_history"},
		{"ALTER INDEX app.river_job_unique_idx RENAME TO gone", "ALTER INDEX app.gone RENAME TO river_job_unique_idx", "migration_history"},
		{"GRANT UPDATE(args) ON app.river_job TO orders_app", "REVOKE UPDATE(args) ON app.river_job FROM orders_app", "migration_postconditions"},
		{"GRANT SELECT ON app.river_queue TO PUBLIC", "REVOKE SELECT ON app.river_queue FROM PUBLIC", "migration_postconditions"},
		{"REVOKE SELECT ON app.initial FROM orders_app", "GRANT SELECT ON app.initial TO orders_app", "migration_postconditions"},
	} {
		func() {
			sql(t, admin, change.apply)
			restored := false
			defer func() {
				if !restored {
					sqlCleanup(t, admin, change.restore)
				}
			}()
			migration(t, run(), change.expected)
			sql(t, admin, change.restore)
			restored = true
		}()
	}
	migration(t, run(), "applied=0")
	t.Run("populated", populated)
}

func populated(t *testing.T) {
	c := pgtest.Start(t)
	root := t.TempDir()

	write(t, root+"/migrations/00001_initial.sql", "-- +goose Up\nCREATE TABLE app.saved(id bigint PRIMARY KEY);\nINSERT INTO app.saved VALUES(42);\n")
	c.Prepare(t, "orders", "app")
	admin := connect(t, c.AdminDSN("orders"))
	options := migrate.Options{Owner: "orders", Roles: []string{"app"}, Dir: root + "/migrations", Config: c.Config("orders_migrator")}
	if n, err := migrate.Run(t.Context(), options); n != 1 || err != nil {
		t.Fatalf("seed populated database: applied=%d, %v", n, err)
	}
	assert(t, admin, "SELECT to_regclass('app.river_job') IS NULL AND to_regrole('orders_worker') IS NULL")
	sql(t, admin, "CREATE ROLE orders_worker LOGIN; GRANT USAGE ON SCHEMA app TO orders_worker; ALTER ROLE orders_worker IN DATABASE orders SET search_path = app, pg_temp")
	sql(t, admin, observeDDL)
	write(t, root+"/migrations/00002_river.sql", string(read(t, fixture+"/orders/migrations/00002_river.sql")))
	write(t, root+"/verify.sql", "SELECT id=42 FROM app.saved;")
	run := func() *exec.Cmd { return c.MigrationFrom(t, fixture+"/orders", root, "orders") }
	migration(t, run(), "applied=1")
	migration(t, run(), "applied=0")
	write(t, root+"/verify.sql", "SELECT id=0 FROM app.saved;")
	migration(t, run(), "migration_postconditions")
	fresh := connect(t, c.AdminDSN("orders"))
	assert(t, fresh, "SELECT count(*)=1 AND bool_and(id=42) FROM app.saved")
	assert(t, fresh, "SELECT count(DISTINCT pid)=1 AND bool_or(command LIKE '%river_migration%') AND bool_or(command LIKE '%GRANT USAGE%') FROM public.observed")
	assert(t, fresh, "SELECT count(*)=8 FROM app.river_migration")
	options.Roles = []string{"app", "worker"}
	if _, err := migrate.Run(t.Context(), options); !errors.Is(err, migrate.ErrHistory) {
		t.Fatalf("expected migration_history after disabling River, got %v", err)
	}
}
