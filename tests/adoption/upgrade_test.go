//go:build integration

package adoption_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgerrcode"
)

func (l *lab) commit(t *testing.T) string {
	t.Helper()
	run(t, l.checkout, "git", "add", "--all")
	run(t, l.checkout, "git", "-c", "user.name=Fixture", "-c", "user.email=data@example.invalid", "commit", "-qm", "Data fixture")
	return run(t, l.checkout, "git", "rev-parse", "HEAD")
}

type delivery struct {
	path, revision, image, runtime string
}

func (l *lab) successor(t *testing.T) (*lab, delivery) {
	t.Helper()
	n := *l
	n.checkout = l.scratch + "/successor"
	run(t, l.root, "git", "clone", "-q", "--no-local", l.checkout, n.checkout)
	fixture := l.root + "/examples/notes"
	write(t, n.checkout+"/examples/notes/verify.sql", read(t, fixture+"/verify.sql"))
	const subtitle = "/migrations/00003_subtitle.sql"
	up, ok := strings.CutPrefix(string(read(t, fixture+subtitle)), "-- +goose Up\n")
	if !ok {
		t.Fatal("expected a transactional expansion")
	}
	write(t, n.checkout+"/examples/notes"+subtitle, []byte(`-- +goose Up
-- +goose StatementBegin
CREATE FUNCTION app.subtitle_label() RETURNS text LANGUAGE plpgsql AS $label$
BEGIN
    RETURN '/*';
END;
$label$;
-- +goose StatementEnd
`+up+`
-- +goose StatementBegin
DO $$
BEGIN
    EXECUTE format('COMMENT ON COLUMN app.note.subtitle IS %L', app.subtitle_label());
END;
$$;
-- +goose StatementEnd
`))
	write(t, n.checkout+"/examples/notes/internal/notes/projection.go", read(t, fixture+"/integration/upgrade/projection.go.txt"))
	revision := n.commit(t)
	n.app = n.checkout + "/notes"
	n.compile(t, n.checkout, n.app, "build", "-tags=integration", "./examples/notes/integration")
	digest := func(b []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(b)) }
	d := delivery{path: l.scratch + "/release", revision: revision, image: digest(read(t, n.app)), runtime: l.runtime}
	n.compile(t, n.checkout, d.path+"/migrate", "build", "./examples/notes/cmd/migrate")
	return &n, d
}

func (l *lab) releaseJob(t *testing.T, d delivery) string {
	t.Helper()
	id := l.prepareJob(t, d)
	docker(t, "start", id)
	return id
}

func (l *lab) prepareJob(t *testing.T, d delivery) string {
	t.Helper()
	return l.create(t, "65532:65532", "/release/migrate", []string{
		"--mount", bind(d.path, "/release"), "--mount", bind(l.scratch+"/notes_migrator", "/run/migration"),
		"-e", "DATA_CA_FILE=/run/migration/ca.crt", "-e", "DATA_PASSWORD_FILE=/run/migration/password", "-e", "DATA_ADDRESS=127.0.0.1:5432",
	}, d.runtime)
}

func containerHasLog(ctx context.Context, id string, needle []byte) (bool, error) {
	out, err := exec.CommandContext(ctx, "docker", "logs", id).CombinedOutput()
	if err != nil {
		return false, err
	}
	return bytes.Contains(out, needle), nil
}

func waitLog(t *testing.T, id, needle string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	target := []byte(needle)
	pending := errors.New("log barrier not yet observed")
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		found, err := containerHasLog(ctx, id, target)
		if err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		if found {
			return struct{}{}, nil
		}
		running, err := exec.CommandContext(ctx, "docker", "inspect", "--format", "{{.State.Running}}", id).Output()
		if err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		if strings.TrimSpace(string(running)) != "true" {
			if foundAfterExit, logErr := containerHasLog(ctx, id, target); logErr == nil && foundAfterExit {
				return struct{}{}, nil
			}
			return struct{}{}, backoff.Permanent(errors.New("isolated observer exited"))
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("missing barrier %s in isolated observer: %v", needle, err)
	}
}

func (l *lab) upgrade(t *testing.T) {
	next, d := l.successor(t)
	t.Logf("Notes linux/%s revision=%s successor=%s migration=sha256:%x",
		l.arch, d.revision, d.image, sha256.Sum256(read(t, d.path+"/migrate")))
	l.probe(t, "TestSeedUpgrade")
	if !t.Run("preflight", func(t *testing.T) {
		out := expectExit(t, next.another(t, "5432", false), 1)
		if !strings.Contains(out, `"phase":"ready"`) || !strings.Contains(out, `"outcome":"unavailable"`) ||
			!strings.Contains(out, `"cause":"`+pgerrcode.UndefinedColumn+`"`) ||
			!strings.Contains(out, `"phase":"postgres_closed"`) || strings.Contains(out, "listen_failed") {
			t.Fatal("candidate did not reject its projection before serving")
		}
	}) {
		return
	}
	for _, trial := range []struct{ name, outcome string }{
		{"TestDDLTimeout", "migration_failed"},
		{"TestLostLock", "migration_session"},
	} {
		name := trial.name
		if !t.Run(name, func(t *testing.T) {
			job := l.prepareJob(t, d)
			observer := l.startProbe(t, name)
			waitLog(t, observer, "table held")
			docker(t, "start", job)
			got := expectExit(t, job, 1)
			var state struct{ StartedAt, FinishedAt time.Time }
			check(t, json.Unmarshal([]byte(docker(t, "inspect", "--format", "{{json .State}}", job)), &state))
			runtime := state.FinishedAt.Sub(state.StartedAt)
			if runtime <= 0 || runtime > 35*time.Second || got != trial.outcome {
				t.Fatalf("expected %s within the migration deadline", trial.outcome)
			}
			result(t, observer, name)
			l.assertDB(t, "SELECT array_agg(version ORDER BY version)=ARRAY[1,2]::bigint[] FROM migrations.applied_checksums")
		}) {
			return
		}
	}
	next.scratch = t.TempDir()
	next.configPath = next.checkout + "/examples/notes/etc/notes.yaml"
	for _, dir := range []string{"notes_app", "valkey"} {
		check(t, os.CopyFS(next.scratch+"/"+dir, os.DirFS(l.scratch+"/"+dir)))
	}
	cache := next.startCache(t)
	app := next.prepareReplica(t, "8086", false)
	adjacent := l.prepareProbe(t, "TestAdjacent")
	a, b := l.prepareJob(t, d), l.prepareJob(t, d)
	observer := l.startProbe(t, "TestUpgrade")
	if !t.Run("concurrent", func(t *testing.T) {
		waitLog(t, observer, "old reader ready")
		docker(t, "start", a, b)
		waitLog(t, observer, "expanded schema ready")
		replies := []string{expectExit(t, a, 0), expectExit(t, b, 0)}
		slices.Sort(replies)
		if !slices.Equal(replies, []string{"applied=0", "applied=1"}) {
			t.Fatal("expected a single applied migration")
		}
		l.assertDB(t, `SELECT app.subtitle_label()='/*' AND col_description(attrelid,attnum)='/*'
			FROM pg_attribute WHERE attrelid='app.note'::regclass AND attname='subtitle'`)
	}) {
		return
	}
	t.Run("compatible", func(t *testing.T) {
		docker(t, "start", app, adjacent)
		result(t, adjacent, "TestAdjacent", "cold", "warm")
		result(t, observer, "TestUpgrade")
		l.migrate(t, "notes", "migration_history")
		stop(t, app)
		stop(t, cache)
		old := l.another(t, "8085", false)
		l.probe(t, "TestReturn")
		stop(t, old)
	})
	t.Run("history", func(t *testing.T) {
		for _, change := range []struct{ apply, restore string }{
			{"UPDATE migrations.goose_db_version SET is_applied=false WHERE version_id=2", "UPDATE migrations.goose_db_version SET is_applied=true WHERE version_id=2"},
			{"UPDATE migrations.goose_db_version SET version_id=9 WHERE version_id=1", "UPDATE migrations.goose_db_version SET version_id=1 WHERE version_id=9"},
			{"INSERT INTO migrations.goose_db_version(version_id,is_applied) VALUES(4,true)", "DELETE FROM migrations.goose_db_version WHERE version_id=4"},
			{"ALTER TABLE migrations.goose_db_version RENAME TO missing", "ALTER TABLE migrations.missing RENAME TO goose_db_version"},
		} {
			func() {
				l.psql(t, "notes", change.apply+";")
				defer l.psql(t, "notes", change.restore+";")
				got := expectExit(t, l.releaseJob(t, d), 1)
				if got != "migration_history" {
					t.Fatal("corrupt migration prefix did not block release")
				}
			}()
		}
		if expectExit(t, l.releaseJob(t, d), 0) != "applied=0" {
			t.Fatal("restored snapshot did not verify")
		}
	})
	t.Run("postconditions", func(t *testing.T) {
		for _, change := range []struct{ apply, restore string }{
			{"REVOKE SELECT (subtitle) ON app.note FROM notes_app", "GRANT SELECT (subtitle) ON app.note TO notes_app"},
			{"GRANT UPDATE (space_id) ON app.note TO notes_app", "REVOKE UPDATE (space_id) ON app.note FROM notes_app"},
			{"GRANT INSERT (space_id,id,title) ON app.note TO notes_app", "REVOKE INSERT (space_id,id,title) ON app.note FROM notes_app"},
			{"GRANT UPDATE (title) ON app.edit TO notes_app", "REVOKE UPDATE (title) ON app.edit FROM notes_app"},
			{"ALTER TABLE app.note DROP CONSTRAINT note_pkey, ADD PRIMARY KEY (space_id,id,title)", "ALTER TABLE app.note DROP CONSTRAINT note_pkey, ADD PRIMARY KEY (space_id,id)"},
			{"ALTER TABLE app.edit DROP CONSTRAINT edit_pkey, ADD PRIMARY KEY (space_id,actor,op,note_id)", "ALTER TABLE app.edit DROP CONSTRAINT edit_pkey, ADD PRIMARY KEY (space_id,actor,op)"},
		} {
			func() {
				l.psql(t, "notes", change.apply+";")
				defer l.psql(t, "notes", change.restore+";")
				got := expectExit(t, l.releaseJob(t, d), 1)
				if got != "migration_postconditions" {
					t.Fatal("empty Up hid a grant or primary-key change")
				}
			}()
		}
		if expectExit(t, l.releaseJob(t, d), 0) != "applied=0" {
			t.Fatal("repaired deployment did not verify")
		}
	})
	t.Run("faults", func(t *testing.T) { l.rehearseFailures(t, next) })
}

func (l *lab) rehearseFailures(t *testing.T, next *lab) {
	rebuild := func() {
		t.Helper()
		l.compile(t, l.checkout, l.scratch+"/migrate", "build", "./examples/notes/cmd/migrate")
	}
	dir := l.checkout + "/examples/notes/migrations"
	file := filepath.Join(dir, "00003_subtitle.sql")
	write(t, file, read(t, next.checkout+"/examples/notes/migrations/00003_subtitle.sql"))
	write(t, l.checkout+"/examples/notes/verify.sql", read(t, next.checkout+"/examples/notes/verify.sql"))
	rebuild()
	l.migrate(t, "notes", "applied=0")
	contents := read(t, file)
	write(t, file, append(contents, '\n'))
	rebuild()
	l.migrate(t, "notes", "migration_history")
	write(t, file, contents)
	rebuild()
	l.migrate(t, "notes", "applied=0")
	fourth := filepath.Join(dir, "00004_regular.sql")
	write(t, fourth, []byte("-- +goose Up\nCREATE TABLE app.marker(v bigint);\nINSERT INTO app.marker SELECT 1/count(*) FROM app.note WHERE id=90;\n"))
	rebuild()
	l.migrate(t, "notes", "migration_failed")
	l.assertDB(t, "SELECT to_regclass('app.marker') IS NULL AND (SELECT max(version_id)=3 FROM migrations.goose_db_version) AND (SELECT max(version)=3 FROM migrations.applied_checksums)")
	l.psql(t, "notes", "INSERT INTO app.note(space_id,id,title) VALUES(1,90,'marker');")
	l.migrate(t, "notes", "applied=1")
	l.migrate(t, "notes", "applied=0")
	l.assertDB(t, "SELECT count(*)=1 AND min(v)=1 FROM app.marker")
	l.psql(t, "notes", "INSERT INTO app.marker(v) SELECT v FROM app.marker;")
	write(t, filepath.Join(dir, "00005_duplicate.sql"), []byte("-- +goose NO TRANSACTION\n-- +goose Up\nCREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_duplicated ON app.marker (v);\n"))
	rebuild()
	l.migrate(t, "notes", "migration_failed")
	l.assertDB(t, `SELECT NOT indisvalid AND NOT indisready AND indislive AND indisunique
   AND pg_get_indexdef(indexrelid,1,true)='v'
   AND (SELECT relowner='notes_migrator'::regrole FROM pg_class WHERE oid=indexrelid)
   AND NOT EXISTS(SELECT FROM pg_constraint WHERE conindid=indexrelid)
   AND (SELECT max(version_id)=4 FROM migrations.goose_db_version)
   FROM pg_index WHERE indexrelid='app.idx_duplicated'::regclass AND indrelid='app.marker'::regclass`)
	l.migrate(t, "notes", "migration_postconditions")
	l.psql(t, "notes", "DROP INDEX CONCURRENTLY app.idx_duplicated;")
	l.psql(t, "notes", "DELETE FROM app.marker WHERE ctid=(SELECT ctid FROM app.marker LIMIT 1);")
	l.migrate(t, "notes", "applied=1")
	l.assertDB(t, `SELECT indisvalid AND indisready AND indislive AND indisunique
   AND pg_get_indexdef(indexrelid,1,true)='v' AND (SELECT max(version_id)=5 FROM migrations.goose_db_version)
   FROM pg_index WHERE indexrelid='app.idx_duplicated'::regclass AND indrelid='app.marker'::regclass`)
}

func (l *lab) assertDB(t *testing.T, sql string) {
	t.Helper()
	if l.psql(t, "notes", sql+";") != "t" {
		t.Fatal("unexpected catalog or persisted values")
	}
}
