//go:build data

package integration_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/probe"
)

func (l *lab) commit(t *testing.T) string {
	t.Helper()
	run(t, l.checkout, "git", "add", "--all")
	run(t, l.checkout, "git", "-c", "user.name=Fixture", "-c", "user.email=data@example.invalid", "commit", "-qm", "Data fixture")
	return run(t, l.checkout, "git", "rev-parse", "HEAD")
}

type delivery struct {
	path, revision, image, hash, runtime string
}

func (l *lab) migrationRuntime(t *testing.T) string {
	t.Helper()
	if l.arch == "amd64" {
		return l.runtime
	}
	ref, indexDigest, _ := strings.Cut(l.runtime, "@")
	raw, err := exec.CommandContext(t.Context(), "docker", "buildx", "imagetools", "inspect", "--raw", l.runtime).Output()
	check(t, err)
	if fmt.Sprintf("sha256:%x", sha256.Sum256(raw)) != indexDigest {
		t.Fatal("static runtime index digest mismatch")
	}
	var index struct {
		Manifests []struct {
			Digest   string `json:"digest"`
			Platform struct {
				OS   string `json:"os"`
				Arch string `json:"architecture"`
			} `json:"platform"`
		} `json:"manifests"`
	}
	check(t, json.Unmarshal(raw, &index))
	var child string
	for _, m := range index.Manifests {
		if m.Platform.OS == "linux" && m.Platform.Arch == "amd64" {
			if child != "" || !strings.HasPrefix(m.Digest, "sha256:") || !idPattern.MatchString(m.Digest[7:]) {
				t.Fatal("ambiguous migration platform")
			}
			child = m.Digest
		}
	}
	if child == "" {
		t.Fatal("missing migration platform")
	}
	return ref + "@" + child
}

func (l *lab) successor(t *testing.T) (*lab, delivery) {
	t.Helper()
	n := *l
	n.checkout = l.scratch + "/successor"
	run(t, l.root, "git", "clone", "-q", "--no-local", l.checkout, n.checkout)
	base := run(t, n.checkout, "git", "rev-parse", "HEAD")
	fixture := l.root + "/tests/adoption/testdata/notes"
	write(t, n.checkout+"/services/notes/verify.sql", read(t, fixture+"/services/notes/verify.sql"))
	const subtitle = "/services/notes/migrations/00003_subtitle.sql"
	up, ok := strings.CutPrefix(string(read(t, fixture+subtitle)), "-- +goose Up\n")
	if !ok {
		t.Fatal("expected a transactional expansion")
	}
	write(t, n.checkout+subtitle, []byte(`-- +goose Up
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
	write(t, n.checkout+"/services/notes/cmd/notes/projection.go", read(t, fixture+"/upgrade/projection.go.txt"))
	revision := n.commit(t)
	run(t, n.checkout, "python3", "-IB", "dev/migrations.py", "check", base)
	n.buildImage(t)
	d := delivery{path: l.scratch + "/release", revision: revision, image: n.manifest(t, revision), runtime: l.migrationRuntime(t)}
	d.hash = run(t, n.checkout, "python3", "-IB", "dev/migrations.py", "package", "notes/notes", d.image, d.path)
	if d.hash != fmt.Sprintf("sha256:%x", sha256.Sum256(read(t, d.path+"/manifest.json"))) {
		t.Fatal("missing manifest identity")
	}
	return &n, d
}

func (l *lab) manifest(t *testing.T, revision string) string {
	t.Helper()
	if docker(t, "image", "inspect", "--format", `{{index .Config.Labels "org.opencontainers.image.revision"}}`, l.app) != revision+"-local" {
		t.Fatal("image revision differs from committed migration fixture")
	}
	archive := t.TempDir() + "/image.tar"
	docker(t, "image", "save", "--output", archive, l.app)
	extract := func(name string) []byte {
		data, err := exec.CommandContext(t.Context(), "tar", "-xOf", archive, name).Output()
		check(t, err)
		return data
	}
	type descriptor struct {
		Digest string `json:"digest"`
	}
	var index struct {
		Manifests []descriptor `json:"manifests"`
	}
	check(t, json.Unmarshal(extract("index.json"), &index))
	if len(index.Manifests) != 1 {
		t.Fatal("expected one exported image manifest")
	}
	digest := index.Manifests[0].Digest
	if !strings.HasPrefix(digest, "sha256:") || !idPattern.MatchString(digest[7:]) {
		t.Fatal("missing manifest digest")
	}
	data := extract("blobs/sha256/" + digest[7:])
	var manifest struct {
		Config descriptor `json:"config"`
	}
	check(t, json.Unmarshal(data, &manifest))
	if digest != fmt.Sprintf("sha256:%x", sha256.Sum256(data)) || manifest.Config.Digest != l.app {
		t.Fatal("image manifest does not describe the tested image")
	}
	return digest
}

func (l *lab) releaseJob(t *testing.T, d delivery) string {
	t.Helper()
	id := l.prepareJob(t, d)
	docker(t, "start", id)
	return id
}

func (l *lab) prepareJob(t *testing.T, d delivery) string {
	t.Helper()
	return l.create(t, "65532:65532", "/release/migrate", []string{"--platform", "linux/amd64", "--workdir", "/release",
		"--mount", bind(d.path, "/release"), "--mount", bind(l.scratch+"/notes_migrator", "/run/migration"),
		"-e", "DATA_CA_FILE=/run/migration/ca.crt", "-e", "DATA_PASSWORD_FILE=/run/migration/password", "-e", "DATA_ADDRESS=127.0.0.1:5432"}, d.runtime,
		"notes", "--release", d.revision, d.image, d.hash)
}

func (l *lab) rejectDelivery(t *testing.T, d delivery) {
	reject := func(name string, bad delivery) {
		t.Helper()
		t.Log("reject", name)
		if got := expectExit(t, l.releaseJob(t, bad), 1); got != "migration_bundle" && got != "migration_sources" {
			t.Fatal("bundle did not fail before admission")
		}
	}
	bad := d
	bad.image = "sha256:" + strings.Repeat("a", 64)
	reject("wrong digest", bad)
	bad = d
	bad.revision = strings.Repeat("b", 40)
	reject("wrong revision", bad)
	bad = d
	bad.hash = "sha256:" + strings.Repeat("c", 64)
	reject("wrong manifest", bad)
	for _, name := range []string{"modified", "missing", "extra", "reordered", "verification", "binary"} {
		bad = d
		bad.path = l.scratch + "/invalid-" + name
		check(t, os.CopyFS(bad.path, os.DirFS(d.path)))
		dir := bad.path + "/services/notes/migrations/"
		file := dir + "00003_subtitle.sql"
		switch name {
		case "modified":
			write(t, file, append(read(t, file), '\n'))
		case "missing":
			check(t, os.Remove(file))
		case "extra":
			write(t, dir+"00004_extra.sql", []byte("-- +goose Up\nSELECT 1;\n"))
		case "reordered":
			path := bad.path + "/manifest.json"
			var manifest map[string]any
			check(t, json.Unmarshal(read(t, path), &manifest))
			slices.Reverse(manifest["files"].([]any))
			data, err := json.Marshal(manifest)
			check(t, err)
			write(t, path, data)
			bad.hash = fmt.Sprintf("sha256:%x", sha256.Sum256(data))
		case "verification":
			write(t, bad.path+"/services/notes/verify.sql", []byte("SELECT true;"))
		case "binary":
			binary := bad.path + "/migrate"
			check(t, os.Chmod(binary, 0755))
			write(t, binary, append(read(t, binary), 0))
			check(t, os.Chmod(binary, 0555))
		}
		reject(name, bad)
	}
	l.assertDB(t, `SELECT array_agg(version ORDER BY version)=ARRAY[1,2]::bigint[]
		AND NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid='app.note'::regclass AND attname='subtitle')
		FROM migrations.release_file`)
}

func waitLog(t *testing.T, id, needle string) {
	t.Helper()
	end := time.Now().Add(20 * time.Second)
	for {
		if strings.Contains(docker(t, "logs", id), needle) {
			return
		}
		if time.Now().After(end) || docker(t, "inspect", "--format", "{{.State.Running}}", id) != "true" {
			t.Fatalf("missing barrier %s in isolated observer", needle)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func (l *lab) notesSnapshot(t *testing.T) string {
	t.Helper()
	return docker(t, "exec", l.pg, "pg_dump", "-U", "postgres", "-n", "app", "-n", "migrations", "notes")
}

func (l *lab) rejectProjection(t *testing.T, reason string) {
	t.Helper()
	out := expectExit(t, l.another(t, "5432", false), 1)
	if !strings.Contains(out, `"phase":"ready"`) || !strings.Contains(out, `"outcome":"`+reason+`"`) ||
		!strings.Contains(out, `"phase":"postgres_closed"`) || strings.Contains(out, "listen_failed") {
		t.Fatal("candidate did not reject its projection before serving")
	}
	l.assertDB(t, "SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE usename='notes_app')")
}

func (l *lab) upgrade(t *testing.T) {
	next, d := l.successor(t)
	t.Logf("Notes linux/%s predecessor=%s successor=%s revision=%s image=%s migration linux/amd64 sha256:%x manifest=%s",
		l.arch, l.app, next.app, d.revision, d.image, sha256.Sum256(read(t, d.path+"/migrate")), d.hash)
	l.probe(t, "TestSeedUpgrade")
	drift := &lab{checkout: l.checkout, scratch: t.TempDir(), app: next.app}
	drift.configure(t, composition{Postgres: true})
	drift.startPostgres(t, "notes")
	t.Cleanup(func() { check(t, probe.StopPostgres(drift.pg)) })
	if !t.Run("preflight", func(t *testing.T) {
		drift.psql(t, "notes", "DROP SCHEMA app, migrations CASCADE;\n"+l.notesSnapshot(t))
		drift.psql(t, "notes", "GRANT CONNECT ON DATABASE notes TO notes_app;")
		drift.rejectProjection(t, "failed")
		drift.psql(t, "notes", "ALTER TABLE app.note ADD COLUMN subtitle bigint; GRANT SELECT (subtitle) ON app.note TO notes_app;")
		drift.rejectProjection(t, "target_rejected")
		drift.assertDB(t, `SELECT title='prior' AND revision=2 AND pg_typeof(subtitle)='bigint'::regtype
			AND (SELECT count(*)=1 FROM app.edit WHERE space_id=1 AND note_id=70 AND actor=7 AND expected=1)
			FROM app.note WHERE space_id=1 AND id=70`)
		drift.psql(t, "notes", "ALTER TABLE app.note ALTER COLUMN subtitle TYPE text, ALTER COLUMN title TYPE varchar;")
		drift.rejectProjection(t, "target_rejected")
		drift.psql(t, "notes", "ALTER TABLE app.note ALTER COLUMN title TYPE text, ALTER COLUMN revision TYPE integer;")
		drift.rejectProjection(t, "target_rejected")
		drift.psql(t, "notes", "ALTER TABLE app.note ALTER COLUMN revision TYPE bigint;")
		if !strings.Contains(expectExit(t, drift.another(t, "5432", false), 1), "listen_failed") {
			t.Fatal("only the repaired projection should reach the occupied PostgreSQL port")
		}
	}) {
		return
	}
	if !t.Run("bundle", func(t *testing.T) { l.rejectDelivery(t, d) }) {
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
			file := "00003_subtitle.sql"
			hash := sha256.Sum256(read(t, d.path+"/services/notes/migrations/"+file))
			if l.psql(t, "notes", "SELECT name||':'||sha256||':'||release FROM migrations.release_file WHERE version=3;") !=
				fmt.Sprintf("%s:sha256:%x:%s", file, hash, d.hash) {
				t.Fatal("interrupted release did not preserve the approved SQL and manifest identity")
			}
		}) {
			return
		}
	}
	next.scratch = t.TempDir()
	next.config = next.checkout + "/services/notes/etc/notes.yaml"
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
		result(t, adjacent, "TestAdjacent")
		result(t, observer, "TestUpgrade")
		l.migrate(t, "migration_history")
		stop(t, app)
		stop(t, cache)
		old := l.another(t, "8085", false)
		l.probe(t, "TestReturn")
		stop(t, old)
	})
	t.Run("history", func(t *testing.T) {
		bundle := d
		bundle.path = drift.scratch + "/release"
		check(t, os.CopyFS(bundle.path, os.DirFS(d.path)))
		restore := "DROP SCHEMA app, migrations CASCADE;\n" + l.notesSnapshot(t)
		for _, change := range []string{
			"UPDATE migrations.goose_db_version SET is_applied=false WHERE version_id=2",
			"UPDATE migrations.goose_db_version SET version_id=9 WHERE version_id=1",
			"INSERT INTO migrations.goose_db_version(version_id,is_applied) VALUES(3,true)",
			"ALTER TABLE migrations.goose_db_version RENAME TO missing",
		} {
			drift.psql(t, "notes", restore)
			drift.psql(t, "notes", change+";")
			if expectExit(t, drift.releaseJob(t, bundle), 1) != "migration_history" {
				t.Fatal("corrupt migration prefix did not block release")
			}
		}
		drift.psql(t, "notes", restore)
		if expectExit(t, drift.releaseJob(t, bundle), 0) != "applied=0" {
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
			l.psql(t, "notes", change.apply+";")
			got := expectExit(t, l.releaseJob(t, d), 1)
			l.psql(t, "notes", change.restore+";")
			if got != "migration_postconditions" {
				t.Fatal("empty Up hid a grant or primary-key change")
			}
		}
		if expectExit(t, l.releaseJob(t, d), 0) != "applied=0" {
			t.Fatal("repaired deployment did not verify")
		}
	})
	t.Run("appendOnly", func(t *testing.T) {
		base := run(t, next.checkout, "git", "rev-parse", "HEAD")
		file := next.checkout + "/services/notes/migrations/00001_notes.sql"
		write(t, file, append(read(t, file), '\n'))
		next.commit(t)
		cmd := exec.CommandContext(t.Context(), "python3", "-IB", "dev/migrations.py", "check", base)
		cmd.Dir = next.checkout
		if out, err := cmd.CombinedOutput(); err == nil || !bytes.Contains(out, []byte("applied migration inputs changed")) {
			t.Fatal("changed SQL did not stop comparison")
		}
	})
	t.Run("faults", func(t *testing.T) { l.rehearseFailures(t, d) })
}

func (l *lab) rehearseFailures(t *testing.T, d delivery) {
	dir := l.checkout + "/services/notes/migrations"
	file := filepath.Join(dir, "00003_subtitle.sql")
	write(t, file, read(t, d.path+"/services/notes/migrations/00003_subtitle.sql"))
	l.migrate(t, "applied=0")
	contents := read(t, file)
	write(t, file, append(contents, '\n'))
	l.migrate(t, "migration_history")
	write(t, file, contents)
	l.migrate(t, "applied=0")
	fourth := filepath.Join(dir, "00004_regular.sql")
	for _, control := range []string{"BEGIN", "COMMIT"} {
		write(t, fourth, []byte("-- +goose Up\nCREATE TABLE app.marker(v bigint);\n"+control+";\n"))
		l.migrate(t, "migration_sources")
		l.assertDB(t, "SELECT to_regclass('app.marker') IS NULL AND count(*)=3 FROM migrations.release_file")
	}
	write(t, fourth, []byte("-- +goose Up\nCREATE TABLE app.marker(v bigint);\nINSERT INTO app.marker SELECT 1/count(*) FROM app.note WHERE id=90;\n"))
	l.migrate(t, "migration_failed")
	l.assertDB(t, "SELECT to_regclass('app.marker') IS NULL AND (SELECT max(version_id)=3 FROM migrations.goose_db_version) AND (SELECT max(version)=4 FROM migrations.release_file)")
	l.psql(t, "notes", "INSERT INTO app.note(space_id,id,title) VALUES(1,90,'marker');")
	l.migrate(t, "applied=1")
	l.migrate(t, "applied=0")
	l.assertDB(t, "SELECT count(*)=1 AND min(v)=1 FROM app.marker")
	write(t, filepath.Join(dir, "00005_concurrent.sql"), []byte("-- +goose NO TRANSACTION\n-- +goose Up\nCREATE INDEX CONCURRENTLY IF NOT EXISTS idx_revision ON app.note (revision) WHERE title <> 'a;b';\n"))
	l.psql(t, "notes", `CREATE FUNCTION migrations.abort_ledger() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'fixture rollback'; END;
 $$;
 CREATE TRIGGER abort_ledger BEFORE INSERT ON migrations.goose_db_version FOR EACH ROW WHEN (NEW.version_id=5) EXECUTE FUNCTION migrations.abort_ledger();`)
	l.migrate(t, "migration_postconditions")
	l.assertDB(t, "SELECT to_regclass('app.idx_revision') IS NULL")
	l.psql(t, "notes", "ALTER FUNCTION migrations.abort_ledger() OWNER TO notes_migrator; REVOKE EXECUTE ON FUNCTION migrations.abort_ledger() FROM PUBLIC;")
	l.migrate(t, "migration_failed")
	l.assertDB(t, `SELECT indisvalid AND indisready AND indislive AND NOT indisunique AND pg_get_expr(indpred,indrelid) LIKE '%a;b%'
   AND (SELECT relowner='notes_migrator'::regrole FROM pg_class WHERE oid=indexrelid)
   AND pg_get_indexdef(indexrelid,1,true)='revision'
   AND NOT EXISTS(SELECT FROM pg_constraint WHERE conindid=indexrelid)
   AND (SELECT max(version_id)=4 FROM migrations.goose_db_version)
   FROM pg_index WHERE indexrelid='app.idx_revision'::regclass AND indrelid='app.note'::regclass`)
	l.psql(t, "notes", "DROP TRIGGER abort_ledger ON migrations.goose_db_version; DROP FUNCTION migrations.abort_ledger();")
	l.migrate(t, "migration_history")
	l.psql(t, "notes", "DROP INDEX CONCURRENTLY app.idx_revision;")
	l.migrate(t, "applied=1")
	l.psql(t, "notes", "INSERT INTO app.marker(v) SELECT v FROM app.marker;")
	write(t, filepath.Join(dir, "00006_duplicate.sql"), []byte("-- +goose NO TRANSACTION\n-- +goose Up\nCREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_duplicated ON app.marker (v);\n"))
	l.migrate(t, "migration_failed")
	l.assertDB(t, `SELECT NOT indisvalid AND NOT indisready AND indislive AND indisunique
   AND pg_get_indexdef(indexrelid,1,true)='v'
   AND (SELECT relowner='notes_migrator'::regrole FROM pg_class WHERE oid=indexrelid)
   AND NOT EXISTS(SELECT FROM pg_constraint WHERE conindid=indexrelid)
   AND (SELECT max(version_id)=5 FROM migrations.goose_db_version)
   FROM pg_index WHERE indexrelid='app.idx_duplicated'::regclass AND indrelid='app.marker'::regclass`)
	l.migrate(t, "migration_history")
	l.psql(t, "notes", "DROP INDEX CONCURRENTLY app.idx_duplicated;")
	l.psql(t, "notes", "DELETE FROM app.marker WHERE ctid=(SELECT ctid FROM app.marker LIMIT 1);")
	l.migrate(t, "applied=1")
	l.assertDB(t, `SELECT indisvalid AND indisready AND indislive AND indisunique
   AND pg_get_indexdef(indexrelid,1,true)='v' AND (SELECT max(version_id)=6 FROM migrations.goose_db_version)
   FROM pg_index WHERE indexrelid='app.idx_duplicated'::regclass AND indrelid='app.marker'::regclass`)
	write(t, filepath.Join(dir, "00007_first.sql"), []byte("-- +goose NO TRANSACTION\n-- +goose Up\nCREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pair ON app.note (title);\n"))
	write(t, filepath.Join(dir, "00008_second.sql"), []byte("-- +goose NO TRANSACTION\n-- +goose Up\nCREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_pair ON app.note (revision);\n"))
	l.migrate(t, "migration_history")
	l.assertDB(t, `SELECT indisvalid AND NOT indisunique AND pg_get_indexdef(indexrelid,1,true)='title' AND (SELECT max(version_id)=7 FROM migrations.goose_db_version) FROM pg_index WHERE indexrelid='app.idx_pair'::regclass`)
}

func (l *lab) assertDB(t *testing.T, sql string) {
	t.Helper()
	if l.psql(t, "notes", sql+";") != "t" {
		t.Fatal("unexpected catalog or persisted values")
	}
}
