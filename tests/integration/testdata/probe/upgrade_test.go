//go:build integration

package probe_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/pressly/goose/v3/lock"

	"example.com/backend/tests/fixtures/pgtest"
)

func waitForSQL(t *testing.T, observer *pgx.Conn, condition string, args ...any) {
	t.Helper()
	pgtest.AwaitSQL(t, observer, 20*time.Second, 2*time.Millisecond, condition, args...)
}

func lockedMigrator(t *testing.T, observer, blocker *pgx.Conn, relation string) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pid, err := backoff.Retry(ctx, func() (int, error) {
		var pid int
		err := observer.QueryRow(ctx, `SELECT COALESCE((
    SELECT a.pid FROM pg_stat_activity a
    JOIN pg_stat_ssl s USING(pid)
    JOIN pg_locks l ON a.pid=l.pid AND l.locktype='advisory' AND l.granted AND l.mode='ExclusiveLock'
    JOIN pg_locks w ON a.pid=w.pid AND w.locktype='relation' AND NOT w.granted
    WHERE a.datname=current_database() AND a.usename='notes_migrator' AND s.ssl
      AND l.objsubid=1 AND ((l.classid::bigint << 32) | l.objid::bigint)=$1
      AND $2=ANY(pg_blocking_pids(a.pid)) AND w.relation=$3::text::regclass
      AND ($3<>'app.note' OR a.query ILIKE '%ALTER TABLE app.note%')
    ), 0)`, lock.DefaultLockID, blocker.PgConn().PID(), relation).Scan(&pid)
		if err != nil {
			return 0, backoff.Permanent(err)
		}
		if pid != 0 {
			return pid, nil
		}
		return 0, errors.New("migrator lock not yet observed")
	}, backoff.WithBackOff(backoff.NewConstantBackOff(2*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("no release lock observed while waiting on %s: %s", relation, sqlState(err))
	}
	return pid
}

func ddlWaiter(t *testing.T, terminate bool) {
	holder := session(t, "postgres")
	observer := session(t, "postgres")
	request(t.Context(), api, "/v1/notes/get", `{"id":70}`).expect(t, 200, `{"title":"prior","revision":2}`)
	before := originalFields(t, observer)
	execSQL(t, holder, "BEGIN; LOCK TABLE app.note IN ACCESS SHARE MODE")
	defer execCleanupSQL(t, holder, "ROLLBACK")
	t.Log("table held")
	pid := lockedMigrator(t, observer, holder, "app.note")
	started := time.Now()
	if terminate {
		assertSQL(t, observer, "SELECT pg_terminate_backend($1,2000)", pid)
	}
	waitForSQL(t, observer, `SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE usename='notes_migrator')`)
	if !terminate && time.Since(started) > 5*time.Second {
		t.Fatal("DDL wait exceeded statement bound")
	}
	execSQL(t, holder, "ROLLBACK")
	if before != originalFields(t, observer) {
		t.Fatal("aborted expansion changed data or edit keys")
	}
	assertSQL(t, observer, `SELECT NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid='app.note'::regclass AND attname='subtitle')
    AND to_regprocedure('app.subtitle_label()') IS NULL
    AND (SELECT array_agg(version_id ORDER BY id)=ARRAY[0,1,2]::bigint[] AND bool_and(is_applied) FROM migrations.goose_db_version)
    AND (SELECT array_agg(version ORDER BY version)=ARRAY[1,2]::bigint[] FROM migrations.applied_checksums)
    AND pg_try_advisory_xact_lock($1)`, lock.DefaultLockID)
}

func TestDDLTimeout(t *testing.T) { ddlWaiter(t, false) }
func TestLostLock(t *testing.T)   { ddlWaiter(t, true) }

func originalFields(t *testing.T, c *pgx.Conn) string {
	t.Helper()
	var fields string
	if err := c.QueryRow(t.Context(), `SELECT jsonb_build_array(
  (SELECT jsonb_agg(jsonb_build_array(space_id,id,title,revision) ORDER BY space_id,id) FROM app.note),
  (SELECT jsonb_agg(to_jsonb(e) ORDER BY space_id,actor,op) FROM app.edit e))::text`).Scan(&fields); err != nil {
		t.Fatal("cannot read original columns and keys")
	}
	return fields
}

func TestSeedUpgrade(t *testing.T) {
	awaitReady(t, api)
	observer := session(t, "postgres")
	execSQL(t, observer, "INSERT INTO app.note(space_id,id,title) VALUES(1,70,'old')")
	request(t.Context(), api, rename, change(70, 1, 70, "prior")).expect(t, 200, `{"revision":2}`)
	assertSQL(t, observer, `SELECT title='prior' AND revision=2 AND
    (SELECT count(*)=1 FROM app.edit WHERE space_id=1 AND note_id=70 AND actor=7 AND expected=1
      AND op='00000046-4c17-41d9-bc14-c391a1c99901' AND title='prior')
    FROM app.note WHERE space_id=1 AND id=70`)
}

func TestUpgrade(t *testing.T) {
	old := session(t, "notes_app")
	observer := session(t, "postgres")
	ctx := t.Context()
	if _, err := old.Prepare(ctx, "old_projection", "SELECT title,revision FROM app.note WHERE space_id=$1 AND id=$2"); err != nil {
		t.Fatal("old statement preparation failed")
	}
	project := func(title string, revision int64) {
		t.Helper()
		var got string
		var version int64
		if err := old.QueryRow(ctx, "old_projection", 1, 70).Scan(&got, &version); err != nil || got != title || version != revision {
			t.Fatal("old prepared statement lost its shape or saw stale values")
		}
	}
	project("prior", 2)
	before := originalFields(t, observer)
	gate := session(t, "postgres")
	execSQL(t, gate, `BEGIN;
    LOCK TABLE app.edit IN ACCESS EXCLUSIVE MODE;
    SAVEPOINT ddl;
    LOCK TABLE app.note IN ACCESS SHARE MODE;
    SAVEPOINT admission;
    LOCK TABLE migrations.applied_checksums IN ACCESS EXCLUSIVE MODE`)
	defer execCleanupSQL(t, gate, "ROLLBACK")
	execSQL(t, observer, "SELECT pg_advisory_lock($1)", lock.DefaultLockID)
	defer execCleanupSQL(t, observer, "SELECT pg_advisory_unlock($1)", lock.DefaultLockID)
	t.Log("old reader ready")
	waitForSQL(t, observer, `SELECT count(*)=2 FROM pg_stat_activity WHERE usename='notes_migrator' AND query ILIKE '%pg_try_advisory_lock%'`)
	assertSQL(t, observer, "SELECT pg_advisory_unlock($1)", lock.DefaultLockID)
	pid := lockedMigrator(t, observer, gate, "migrations.applied_checksums")
	execSQL(t, gate, "ROLLBACK TO admission")
	if lockedMigrator(t, observer, gate, "app.note") != pid {
		t.Fatal("migration changed session between admission and DDL")
	}
	execSQL(t, gate, "ROLLBACK TO ddl")
	if lockedMigrator(t, observer, gate, "app.edit") != pid {
		t.Fatal("migration changed session between DDL and verification")
	}
	execSQL(t, gate, "ROLLBACK")
	waitForSQL(t, observer, "SELECT EXISTS (SELECT FROM migrations.goose_db_version WHERE version_id=3 AND is_applied)")
	if before != originalFields(t, observer) {
		t.Fatal("upgrade modified a previous value or key")
	}
	project("prior", 2)
	assertSQL(t, old, "SELECT count(*)=1 FROM pg_prepared_statements WHERE name='old_projection'")
	assertSQL(t, old, "SELECT subtitle IS NULL AND title='prior' AND revision=2 FROM app.note WHERE id=70 AND space_id=1")
	assertSQL(t, observer, "SELECT array_agg(version_id ORDER BY id)=ARRAY[0,1,2,3]::bigint[] AND bool_and(is_applied) FROM migrations.goose_db_version")
	request(ctx, api, "/v1/notes/get", `{"id":70}`).expect(t, 200, `{"title":"prior","revision":2}`)
	t.Log("expanded schema ready")
	waitForSQL(t, observer, "SELECT revision=4 FROM app.note WHERE space_id=1 AND id=70")
	project("old again", 4)
}

func TestAdjacent(t *testing.T) {
	const current = "http://127.0.0.1:8086"
	awaitReady(t, current)
	op := session(t, "postgres")
	ctx := t.Context()
	request(ctx, current, "/v1/notes/get", `{"id":70}`).expect(t, 200, `{"title":"prior","revision":2,"subtitle":null}`)
	execSQL(t, op, "UPDATE app.note SET subtitle='kept' WHERE space_id=1 AND id=70")
	request(ctx, current, rename, change(70, 2, 71, "next")).expect(t, 200, `{"revision":3}`)
	request(ctx, api, "/v1/notes/get", `{"id":70}`).expect(t, 200, `{"title":"next","revision":3}`)
	request(ctx, api, rename, change(70, 3, 72, "old again")).expect(t, 200, `{"revision":4}`)
	request(ctx, current, "/v1/notes/get", `{"id":70}`).expect(t, 200, `{"title":"old again","revision":4,"subtitle":"kept"}`)
	const public = `{"title":"old again","revision":4}`
	cold := request(ctx, current, display, item(70))
	execSQL(t, op, "BEGIN; LOCK TABLE app.note IN ACCESS EXCLUSIVE MODE")
	defer execCleanupSQL(t, op, "ROLLBACK")
	warm := request(ctx, current, display, item(70))
	execSQL(t, op, "ROLLBACK")
	t.Run("cold", func(t *testing.T) { cold.expect(t, 200, public) })
	t.Run("warm", func(t *testing.T) { warm.expect(t, 200, public) })
	request(ctx, current, rename, change(70, 1, 70, "prior")).expect(t, 200, `{"revision":2}`)
	execSQL(t, op, "REVOKE SELECT (subtitle) ON app.note FROM notes_app")
	defer execCleanupSQL(t, op, "GRANT SELECT (subtitle) ON app.note TO notes_app")
	get(ctx, current, "/readyz").expect(t, 503, "unavailable")
	get(ctx, api, "/readyz").expect(t, 200, "")
	execSQL(t, op, "GRANT SELECT (subtitle) ON app.note TO notes_app")
	get(ctx, current, "/readyz").expect(t, 200, "")
}

func TestReturn(t *testing.T) {
	const back = "http://127.0.0.1:8085"
	awaitReady(t, back)
	request(t.Context(), back, "/v1/notes/get", `{"id":70}`).expect(t, 200, `{"title":"old again","revision":4}`)
	request(t.Context(), back, rename, change(70, 1, 70, "prior")).expect(t, 200, `{"revision":2}`)
	request(t.Context(), back, rename, change(70, 2, 71, "next")).expect(t, 200, `{"revision":3}`)
	request(t.Context(), back, rename, change(70, 3, 72, "old again")).expect(t, 200, `{"revision":4}`)
	observer := session(t, "postgres")
	assertSQL(t, observer, `SELECT title='old again' AND revision=4 AND subtitle='kept'
   AND (SELECT array_agg(expected ORDER BY expected)=ARRAY[1,2,3]::bigint[] FROM app.edit WHERE space_id=1 AND note_id=70 AND actor=7)
   FROM app.note WHERE space_id=1 AND id=70`)
}
