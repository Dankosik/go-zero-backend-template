//go:build integration

package database_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/jobs/migrate"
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

func sha256Hex(data []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(data)) }

func startMigrationProc(t *testing.T, cmd *exec.Cmd) *probe.Process {
	t.Helper()
	return probe.StartProcess(t, probe.ProcessConfig{
		Dir: cmd.Dir,
		Env: cmd.Env,
	}, cmd.Path, cmd.Args[1:]...)
}

func TestRiverMigration(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "orders", "app,worker")
	run := func(t *testing.T) *exec.Cmd { return c.Migration(t, fixture+"/orders", "orders") }
	admin := connect(t, c.AdminDSN("orders"))
	sql(t, admin, observeDDL)
	for _, step := range []struct {
		label, needle string
		version       int
	}{
		{"bootstrap", "create table migrations.applied_checksums", -1},
		{"admitted", "river_migration(", 0},
		{"enum", "river_migration_old", 4},
		{"migration_line", "river_job_state_in_bitmask", 5},
		{"bitmask", "river_notification", 6},
		{"before_goose", "create table app.order_draft", 8},
	} {
		if !t.Run(step.label, func(t *testing.T) {
			sql(t, admin, "INSERT INTO public.barrier VALUES ('"+step.needle+"')")
			defer sqlCleanup(t, admin, "DELETE FROM public.barrier")
			proc := startMigrationProc(t, run(t))
			pid := waitFor(t, admin, `SELECT coalesce(max(pid),0) FROM pg_stat_activity WHERE usename='orders_migrator' AND wait_event='PgSleep'`)
			assert(t, admin, fmt.Sprintf("SELECT count(*)=1 AND bool_and(pid=%d) FROM pg_locks WHERE locktype='advisory' AND granted AND objid=4097083626", pid))
			if step.version == 4 {
				other := startMigrationProc(t, run(t))
				waitFor(t, admin, `SELECT coalesce(max(pid),0) FROM pg_stat_activity WHERE usename='orders_migrator' AND query LIKE '%pg_try_advisory_lock%' AND state='idle'`)
				assert(t, admin, "SELECT count(*)=1 FROM pg_locks WHERE locktype='advisory' AND granted AND objid=4097083626")
				check(t, other.Kill())
				if other.Wait() == nil {
					t.Fatal("competing migration passed protected DDL")
				}
			}
			assert(t, admin, fmt.Sprintf("SELECT pg_terminate_backend(%d, 1000)", pid))
			if proc.Wait() == nil || !strings.Contains(proc.Output(), "migration_session") {
				t.Fatalf("lost backend unexpectedly continued: %s", proc.Output())
			}
			sql(t, admin, "DELETE FROM public.barrier")
			fresh := connect(t, c.AdminDSN("orders"))
			if step.version < 0 {
				assert(t, fresh, "SELECT to_regclass('migrations.goose_db_version') IS NULL AND to_regclass('migrations.applied_checksums') IS NULL")
				return
			}
			assert(t, fresh, "SELECT count(*)=0 FROM migrations.applied_checksums")
			if step.version == 0 {
				assert(t, fresh, "SELECT to_regclass('app.river_migration') IS NULL")
			} else {
				assert(t, fresh, fmt.Sprintf("SELECT array_agg(version ORDER BY version)=ARRAY(SELECT generate_series(1,%d)::bigint) FROM app.river_migration", step.version))
			}
			assert(t, fresh, "SELECT to_regclass('app.order_draft') IS NULL")
		}) {
			return
		}
	}
	migration(t, run(t), "applied=3")
	migration(t, run(t), "applied=0")
	assert(t, admin, "SELECT count(*)=8 AND bool_and(line='main') FROM app.river_migration")
	assert(t, admin, "SELECT array_agg(version ORDER BY version)=ARRAY[1,2,3]::bigint[] FROM migrations.applied_checksums")
	sql(t, admin, "REVOKE SELECT ON app.request_receipt FROM orders_app")
	migration(t, run(t), "migration_postconditions")
	sql(t, admin, "GRANT SELECT ON app.request_receipt TO orders_app")
	migration(t, run(t), "applied=0")

	sql(t, admin, "DELETE FROM app.river_migration WHERE version=4")
	out, err := run(t).CombinedOutput()
	if err == nil {
		t.Fatalf("expected failure when River migration version 4 is missing, got %q", out)
	}
	sql(t, admin, "INSERT INTO app.river_migration(line,version) VALUES('main',4)")
	migration(t, run(t), "applied=0")

	t.Run("populated", populated)
}

func TestMigrationChecksumsAndPostconditions(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "orders", "app")
	admin := connect(t, c.AdminDSN("orders"))
	sql(t, admin, observeDDL)

	mig1 := "-- +goose Up\nCREATE TABLE app.initial(id bigint PRIMARY KEY, code text NOT NULL);\nGRANT SELECT ON app.initial TO orders_app;\n"
	mig2 := "-- +goose Up\nCREATE TABLE app.secondary(id bigint PRIMARY KEY);\nGRANT SELECT ON app.secondary TO orders_app;\n"
	verify := "SELECT has_table_privilege('orders_app','app.initial','SELECT') AND has_table_privilege('orders_app','app.secondary','SELECT');"

	baseFS := func() fstest.MapFS {
		return fstest.MapFS{
			"00001_initial.sql":   &fstest.MapFile{Data: []byte(mig1)},
			"00002_secondary.sql": &fstest.MapFile{Data: []byte(mig2)},
		}
	}
	opts := func(fsys fstest.MapFS) migrate.Options {
		return migrate.Options{
			Owner:  "orders",
			Roles:  []string{"app"},
			Base:   migrate.Input{FS: fsys, VerifySQL: verify},
			Config: c.Config("orders_migrator"),
		}
	}

	applied, err := migrate.Run(t.Context(), opts(baseFS()))
	if applied != 2 || err != nil {
		t.Fatalf("initial run: applied=%d err=%v, want applied=2 err=nil", applied, err)
	}
	assert(t, admin, fmt.Sprintf(
		"SELECT count(*)=2 AND bool_and((version=1 AND filename='00001_initial.sql' AND sha256='%s') OR (version=2 AND filename='00002_secondary.sql' AND sha256='%s')) FROM migrations.applied_checksums",
		sha256Hex([]byte(mig1)), sha256Hex([]byte(mig2)),
	))
	assert(t, admin, "SELECT count(DISTINCT pid)=1 FROM public.observed")

	applied, err = migrate.Run(t.Context(), opts(baseFS()))
	if applied != 0 || err != nil {
		t.Fatalf("noop run: applied=%d err=%v, want applied=0 err=nil", applied, err)
	}

	sql(t, admin, "REVOKE SELECT ON app.initial FROM orders_app")
	if _, err := migrate.Run(t.Context(), opts(baseFS())); !errors.Is(err, migrate.ErrPostconditions) || !strings.Contains(err.Error(), "postcondition check 1 failed") {
		t.Errorf("noop verify.sql failure got %v, want ErrPostconditions for check 1", err)
	}
	sql(t, admin, "GRANT SELECT ON app.initial TO orders_app")
	if applied, err := migrate.Run(t.Context(), opts(baseFS())); applied != 0 || err != nil {
		t.Fatalf("restored noop run: applied=%d err=%v", applied, err)
	}
	const privateTable = "private_postcondition_canary"
	badCheck := opts(baseFS())
	badCheck.SchemaVerifySQL = []string{" ", "SELECT true FROM app." + privateTable}
	applied, err = migrate.Run(t.Context(), badCheck)
	if applied != 0 || !errors.Is(err, migrate.ErrPostconditions) || !strings.Contains(err.Error(), "postcondition check 2 failed") {
		t.Errorf("second postcondition got applied=%d err=%v, want applied=0 with ErrPostconditions for check 2", applied, err)
	}
	_, hasDriverError := errors.AsType[*pgconn.PgError](err)
	if hasDriverError || (err != nil && strings.Contains(err.Error(), privateTable)) {
		t.Errorf("postcondition leaked a PostgreSQL error: %v", err)
	}

	edited := baseFS()
	edited["00001_initial.sql"] = &fstest.MapFile{Data: []byte(mig1 + "-- edited\n")}
	edited["00003_blocked.sql"] = &fstest.MapFile{Data: []byte("-- +goose Up\nCREATE TABLE app.blocked(id int);\n")}
	if _, err := migrate.Run(t.Context(), opts(edited)); !errors.Is(err, migrate.ErrHistory) {
		t.Fatalf("modified applied migration got %v, want ErrHistory", err)
	}
	assert(t, admin, "SELECT to_regclass('app.blocked') IS NULL")

	renamed := fstest.MapFS{
		"00001_renamed.sql":   &fstest.MapFile{Data: []byte(mig1)},
		"00002_secondary.sql": &fstest.MapFile{Data: []byte(mig2)},
		"00003_blocked.sql":   &fstest.MapFile{Data: []byte("-- +goose Up\nCREATE TABLE app.blocked(id int);\n")},
	}
	if _, err := migrate.Run(t.Context(), opts(renamed)); !errors.Is(err, migrate.ErrHistory) {
		t.Fatalf("renamed applied migration got %v, want ErrHistory", err)
	}
	assert(t, admin, "SELECT to_regclass('app.blocked') IS NULL")

	deleted := fstest.MapFS{
		"00002_secondary.sql": &fstest.MapFile{Data: []byte(mig2)},
	}
	if _, err := migrate.Run(t.Context(), opts(deleted)); !errors.Is(err, migrate.ErrHistory) {
		t.Fatalf("deleted applied migration got %v, want ErrHistory", err)
	}

	sql(t, admin, "DROP TABLE migrations.applied_checksums")
	assert(t, admin, "SELECT to_regclass('migrations.applied_checksums') IS NULL AND to_regclass('migrations.goose_db_version') IS NOT NULL")
	withThird := baseFS()
	mig3 := "-- +goose Up\nCREATE TABLE app.third(id bigint PRIMARY KEY);\n"
	withThird["00003_third.sql"] = &fstest.MapFile{Data: []byte(mig3)}
	applied, err = migrate.Run(t.Context(), opts(withThird))
	if applied != 1 || err != nil {
		t.Fatalf("backfill from goose_db_version without applied_checksums: applied=%d err=%v, want applied=1 err=nil", applied, err)
	}
	assert(t, admin, "SELECT array_agg(version ORDER BY version)=ARRAY[1,2,3]::bigint[] FROM migrations.applied_checksums")
	tamperedAfterBackfill := fstest.MapFS{
		"00001_initial.sql":   &fstest.MapFile{Data: []byte(mig1 + "-- tampered\n")},
		"00002_secondary.sql": &fstest.MapFile{Data: []byte(mig2)},
		"00003_third.sql":     &fstest.MapFile{Data: []byte(mig3)},
	}
	if _, err := migrate.Run(t.Context(), opts(tamperedAfterBackfill)); !errors.Is(err, migrate.ErrHistory) {
		t.Fatalf("tampered migration after backfill got %v, want ErrHistory", err)
	}

	sql(t, admin, "INSERT INTO app.initial(id, code) VALUES (1, 'dup'), (2, 'dup')")
	withInvalidIdx := fstest.MapFS{
		"00001_initial.sql":   &fstest.MapFile{Data: []byte(mig1)},
		"00002_secondary.sql": &fstest.MapFile{Data: []byte(mig2)},
		"00003_third.sql":     &fstest.MapFile{Data: []byte(mig3)},
		"00004_unique_code.sql": &fstest.MapFile{Data: []byte(
			"-- +goose NO TRANSACTION\n-- +goose Up\nCREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS initial_code_idx ON app.initial (code);\n",
		)},
	}
	if _, err := migrate.Run(t.Context(), opts(withInvalidIdx)); err == nil {
		t.Fatal("expected concurrent unique index build on duplicate rows to fail")
	}
	assert(t, admin, "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid WHERE c.relname='initial_code_idx' AND NOT i.indisvalid)")
	if _, err := migrate.Run(t.Context(), opts(withInvalidIdx)); !errors.Is(err, migrate.ErrPostconditions) || !strings.Contains(err.Error(), "invalid index in app schema") || strings.Contains(err.Error(), "initial_code_idx") {
		t.Errorf("rerun with invalid index got %v, want redacted ErrPostconditions for index validity", err)
	}
	sql(t, admin, "DROP INDEX app.initial_code_idx; DELETE FROM app.initial WHERE id=2")
	if applied, err := migrate.Run(t.Context(), opts(withInvalidIdx)); applied != 1 || err != nil {
		t.Fatalf("repaired concurrent unique index run: applied=%d err=%v, want applied=1 err=nil", applied, err)
	}
}

func TestWorkerOnlyRiver(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "dispatch", "app,worker")
	o := migrate.Options{
		Owner: "dispatch", Roles: []string{"app", "worker"}, Config: c.Config("dispatch_migrator"),
		Base: migrate.Input{FS: fstest.MapFS{
			"00001_river.sql": &fstest.MapFile{Data: []byte(platformSchema(t, "jobs/migrate/schema.sql"))},
		}},
		River:           jobsmigrate.Apply,
		SchemaVerifySQL: []string{jobsmigrate.VerifyWorkerOnlySQL},
	}
	if n, err := migrate.Run(t.Context(), o); n != 1 || err != nil {
		t.Fatalf("install River: applied=%d err=%v", n, err)
	}
	app := connect(t, c.DSN("dispatch_app"))
	deny(t, app, "SELECT * FROM app.river_job")
	admin := connect(t, c.AdminDSN("dispatch"))
	sql(t, admin, "GRANT UPDATE(args) ON app.river_job TO dispatch_worker")
	if n, err := migrate.Run(t.Context(), o); n != 0 || !errors.Is(err, migrate.ErrPostconditions) {
		t.Fatalf("extra worker update: applied=%d err=%v", n, err)
	}
	sql(t, admin, "REVOKE UPDATE(args) ON app.river_job FROM dispatch_worker")
	o.Extra = []migrate.Input{{FS: fstest.MapFS{
		"00002_enqueue_app.sql": &fstest.MapFile{Data: []byte(platformSchema(t, "jobs/migrate/enqueue_app.sql"))},
	}}}
	o.SchemaVerifySQL = []string{jobsmigrate.VerifyWorkerWithAppEnqueueSQL}
	if n, err := migrate.Run(t.Context(), o); n != 1 || err != nil {
		t.Fatalf("add producer: applied=%d err=%v", n, err)
	}
	sql(t, app, "SELECT * FROM app.river_job")
	deny(t, app, "UPDATE app.river_job SET state='completed'")
}

func TestPlatformSnapshots(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "service", "app,worker")
	snapshot := func(path string) *fstest.MapFile {
		return &fstest.MapFile{Data: []byte(platformSchema(t, path))}
	}
	files := fstest.MapFS{
		"00001_receipt.sql":      snapshot("idempotency/schema.sql"),
		"00002_inbox.sql":        snapshot("inbox/consume/schema.sql"),
		"00003_sessions.sql":     snapshot("identity/browser/schema.sql"),
		"00004_sessions_app.sql": snapshot("identity/browser/grant_app.sql"),
	}
	checks := func(extra ...string) []string {
		return append([]string{migrate.VerifyReceiptSQL, migrate.VerifyInboxSQL, migrate.VerifySessionsSQL}, extra...)
	}
	o := migrate.Options{
		Owner: "service", Roles: []string{"app", "worker"}, Config: c.Config("service_migrator"),
		Base:            migrate.Input{FS: files},
		SchemaVerifySQL: checks(),
	}
	if n, err := migrate.Run(t.Context(), o); n != 4 || err != nil {
		t.Fatalf("install without River: applied=%d err=%v", n, err)
	}
	app := connect(t, c.DSN("service_app"))
	worker := connect(t, c.DSN("service_worker"))
	assert(t, app, "SELECT to_regclass('app.river_job') IS NULL")
	sql(t, app, `INSERT INTO app.identity_sessions VALUES ('h', gen_random_uuid(), 'issuer', 'client', 'subject', 'id', now(), now())`)
	sql(t, worker, "SELECT * FROM app.inbox")
	deny(t, worker, "SELECT * FROM app.request_receipt")
	deny(t, worker, "SELECT * FROM app.identity_sessions")
	deny(t, app, "SELECT * FROM app.inbox")
	deny(t, app, "DELETE FROM app.request_receipt")

	files["00005_river.sql"] = snapshot("jobs/migrate/schema.sql")
	files["00006_mail.sql"] = snapshot("mail/enqueue/schema.sql")
	o.River = jobsmigrate.Apply
	o.SchemaVerifySQL = checks(jobsmigrate.VerifyWorkerOnlySQL, migrate.VerifyMailDeliveryOnlySQL)
	if n, err := migrate.Run(t.Context(), o); n != 2 || err != nil {
		t.Fatalf("add worker: applied=%d err=%v", n, err)
	}
	assert(t, app, "SELECT subject='subject' FROM app.identity_sessions")
	deny(t, app, "INSERT INTO app.mail_deliveries(delivery_id) VALUES (gen_random_uuid())")
	deny(t, worker, "INSERT INTO app.mail_deliveries(delivery_id) VALUES (gen_random_uuid())")
	sql(t, worker, "SELECT * FROM app.mail_deliveries")
	files["00007_enqueue_app.sql"] = snapshot("jobs/migrate/enqueue_app.sql")
	files["00008_mail_app.sql"] = snapshot("mail/enqueue/enqueue_app.sql")
	o.SchemaVerifySQL = checks(jobsmigrate.VerifyWorkerWithAppEnqueueSQL, migrate.VerifyMailWithAppEnqueueSQL)
	if n, err := migrate.Run(t.Context(), o); n != 2 || err != nil {
		t.Fatalf("add API producer: applied=%d err=%v", n, err)
	}
	const enqueue = `INSERT INTO app.mail_deliveries
		(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
		VALUES (gen_random_uuid(), current_user, 'transaction', gen_random_uuid(), 'receipt', 1, now())`
	sql(t, app, enqueue)
	deny(t, worker, enqueue)
	deny(t, app, "SELECT * FROM app.mail_deliveries")
	deny(t, app, "CREATE TABLE app.unexpected(id integer)")
	files["00009_mail_worker.sql"] = snapshot("mail/enqueue/enqueue_worker.sql")
	o.SchemaVerifySQL = checks(jobsmigrate.VerifyWorkerWithAppEnqueueSQL, migrate.VerifyMailWithAppAndWorkerEnqueueSQL)
	if n, err := migrate.Run(t.Context(), o); n != 1 || err != nil {
		t.Fatalf("add worker producer: applied=%d err=%v", n, err)
	}
	sql(t, worker, enqueue)
	assert(t, worker, "SELECT count(*)=2 FROM app.mail_deliveries")
	deny(t, worker, "UPDATE app.mail_deliveries SET source_id=gen_random_uuid()")
	deny(t, worker, "ALTER TABLE app.mail_deliveries DROP COLUMN source_id")
	admin := connect(t, c.AdminDSN("service"))
	plan, err := o.Plan()
	check(t, err)
	assertSQL(t, t.Context(), admin, "SELECT array_agg(filename ORDER BY version)=$1 FROM migrations.applied_checksums", plan.Files)
	for _, drift := range []string{
		"INSERT(status) ON app.mail_deliveries",
		"UPDATE(response) ON app.request_receipt",
		"SELECT(event_id) ON app.inbox",
		"TRUNCATE ON app.identity_sessions",
	} {
		sql(t, admin, "GRANT "+drift+" TO service_app")
		if n, err := migrate.Run(t.Context(), o); n != 0 || !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("unexpected %s: applied=%d err=%v", drift, n, err)
		}
		sql(t, admin, "REVOKE "+drift+" FROM service_app")
	}
	if n, err := migrate.Run(t.Context(), o); n != 0 || err != nil {
		t.Fatalf("repeat: applied=%d err=%v", n, err)
	}
}

func TestLocalMailPrivilegesUpgrade(t *testing.T) {
	c := pgtest.Start(t)
	for _, tc := range []struct {
		owner, base, wantUpgrade string
	}{
		{"booking", "booking/schema", "applied=1"},
		{"invitations", "invitations", "applied=2"},
	} {
		owner := tc.owner
		t.Run(owner, func(t *testing.T) {
			c.Prepare(t, owner, "app,worker")
			base := "../../../examples/" + tc.base
			jobs := "../../../examples/" + owner + "/jobs"
			const legacy = "00003_river.sql"
			n, err := migrate.Run(t.Context(), migrate.Options{
				Owner:  owner,
				Roles:  []string{"app", "worker"},
				Config: c.Config(owner + "_migrator"),
				River:  jobsmigrate.Apply,
				Base:   migrate.Input{FS: os.DirFS(base + "/migrations")},
				Extra: []migrate.Input{{FS: fstest.MapFS{
					legacy: &fstest.MapFile{Data: read(t, jobs+"/migrations/"+legacy)},
				}}},
			})
			if n != 3 || err != nil {
				t.Fatalf("previous release: applied=%d err=%v", n, err)
			}
			app := connect(t, c.DSN(owner+"_app"))
			worker := connect(t, c.DSN(owner+"_worker"))
			const insert = `INSERT INTO app.mail_deliveries
				(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
				VALUES (gen_random_uuid(), current_user, 'transaction', gen_random_uuid(), 'receipt', 1, now())`
			sql(t, app, insert)
			assert(t, worker, "SELECT has_any_column_privilege('app.mail_deliveries', 'INSERT')")
			run := func() *exec.Cmd { return c.Migration(t, jobs, owner) }
			migration(t, run(), tc.wantUpgrade)
			deny(t, worker, insert)
			assert(t, worker, "SELECT count(*)=1 AND bool_and(status='pending') FROM app.mail_deliveries")
			migration(t, run(), "applied=0")
			admin := connect(t, c.AdminDSN(owner))
			for _, change := range []struct{ breakGrant, restore string }{
				{"REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM " + owner + "_app", "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO " + owner + "_app"},
				{"REVOKE UPDATE(provider_message_id) ON app.mail_deliveries FROM " + owner + "_worker", "GRANT UPDATE(provider_message_id) ON app.mail_deliveries TO " + owner + "_worker"},
				{"GRANT INSERT(send_by) ON app.mail_deliveries TO " + owner + "_worker", "REVOKE INSERT(send_by) ON app.mail_deliveries FROM " + owner + "_worker"},
			} {
				sql(t, admin, change.breakGrant)
				migration(t, run(), "migration_postconditions")
				sql(t, admin, change.restore)
				migration(t, run(), "applied=0")
			}
		})
	}
}

func populated(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "orders", "app")
	admin := connect(t, c.AdminDSN("orders"))

	mig1 := []byte("-- +goose Up\nCREATE TABLE app.saved(id bigint PRIMARY KEY);\nINSERT INTO app.saved VALUES(42);\n")
	stage1 := migrate.Options{
		Owner:  "orders",
		Roles:  []string{"app"},
		Base:   migrate.Input{FS: fstest.MapFS{"00001_initial.sql": &fstest.MapFile{Data: mig1}}},
		Config: c.Config("orders_migrator"),
	}
	if n, err := migrate.Run(t.Context(), stage1); n != 1 || err != nil {
		t.Fatalf("seed populated database: applied=%d, %v", n, err)
	}
	assert(t, admin, "SELECT to_regclass('app.river_job') IS NULL AND to_regrole('orders_worker') IS NULL")
	sql(t, admin, "CREATE ROLE orders_worker LOGIN; GRANT USAGE ON SCHEMA app TO orders_worker; ALTER ROLE orders_worker IN DATABASE orders SET search_path = app, pg_temp")
	sql(t, admin, observeDDL)

	riverSQL := read(t, fixture+"/orders/migrations/00002_river.sql")
	stage2 := migrate.Options{
		Owner: "orders",
		Roles: []string{"app", "worker"},
		River: jobsmigrate.Apply,
		Base: migrate.Input{
			FS: fstest.MapFS{
				"00001_initial.sql": &fstest.MapFile{Data: mig1},
				"00002_river.sql":   &fstest.MapFile{Data: riverSQL},
			},
			VerifySQL: "SELECT id=42 FROM app.saved;",
		},
		Config: c.Config("orders_migrator"),
	}
	if n, err := migrate.Run(t.Context(), stage2); n != 1 || err != nil {
		t.Fatalf("stage2 migrate: applied=%d err=%v, want applied=1 err=nil", n, err)
	}
	if n, err := migrate.Run(t.Context(), stage2); n != 0 || err != nil {
		t.Fatalf("stage2 noop migrate: applied=%d err=%v, want applied=0 err=nil", n, err)
	}
	stage2BadVerify := stage2
	stage2BadVerify.Base.VerifySQL = "SELECT id=0 FROM app.saved;"
	if _, err := migrate.Run(t.Context(), stage2BadVerify); !errors.Is(err, migrate.ErrPostconditions) {
		t.Fatalf("stage2 bad verify got %v, want ErrPostconditions", err)
	}

	fresh := connect(t, c.AdminDSN("orders"))
	assert(t, fresh, "SELECT count(*)=1 AND bool_and(id=42) FROM app.saved")
	assert(t, fresh, "SELECT count(DISTINCT pid)=1 AND bool_or(command LIKE '%river_migration%') AND bool_or(command LIKE '%GRANT USAGE%') FROM public.observed")
	assert(t, fresh, "SELECT count(*)=8 FROM app.river_migration")

	stage1.Roles = []string{"app", "worker"}
	if _, err := migrate.Run(t.Context(), stage1); !errors.Is(err, migrate.ErrHistory) {
		t.Fatalf("expected ErrHistory after disabling River, got %v", err)
	}
}
