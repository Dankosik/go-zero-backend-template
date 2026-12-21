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
)

func (l *lab) commit(t *testing.T) string {
	t.Helper()
	date := run(t, l.root, "git", "log", "-1", "--format=%cI", "--", "tests/adoption/testdata/notes")
	t.Setenv("GIT_AUTHOR_DATE", date)
	t.Setenv("GIT_COMMITTER_DATE", date)
	run(t, l.product, "git", "add", "--all")
	run(t, l.product, "git", "-c", "user.name=Fixture", "-c", "user.email=data@example.invalid", "commit", "-qm", "Data fixture")
	return run(t, l.product, "git", "rev-parse", "HEAD")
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
	n.product = l.scratch + "/successor"
	run(t, l.root, "git", "clone", "-q", "--no-local", l.product, n.product)
	run(t, n.product, "just", "tools")
	base := run(t, n.product, "git", "rev-parse", "HEAD")
	n.edit(t, "api/http/notes.api", "type GetNoteResponse {", "type GetNoteResponse {\n    Subtitle *string `json:\"subtitle\"`")
	const repo = "services/notes/internal/repository/notes.go"
	n.edit(t, repo, "type Note struct {", "type Note struct {\n    Subtitle *string")
	n.edit(t, repo, "SELECT space_id, id, title, revision FROM app.note", "SELECT space_id, id, title, revision, subtitle FROM app.note")
	n.edit(t, repo, "SELECT title, revision FROM app.note", "SELECT title, revision, subtitle FROM app.note")
	n.edit(t, repo, "Scan(&note.Title, &note.Revision)", "Scan(&note.Title, &note.Revision, &note.Subtitle)")
	n.edit(t, "services/notes/internal/logic/getnotelogic.go", "Title: note.Title, Revision: note.Revision", "Title: note.Title, Revision: note.Revision, Subtitle: note.Subtitle")
	for _, file := range []string{"services/notes/migrations/00003_subtitle.sql", "services/notes/verify.sql"} {
		write(t, n.product+"/"+file, read(t, l.root+"/tests/adoption/testdata/notes/"+file))
	}
	subtitle := n.product + "/services/notes/migrations/00003_subtitle.sql"
	write(t, subtitle, append(read(t, subtitle), `
-- +goose StatementBegin
CREATE FUNCTION app.subtitle_label() RETURNS text LANGUAGE plpgsql AS $label$
BEGIN
    RETURN '/*';
END;
$label$;
-- +goose StatementEnd
-- +goose StatementBegin
DO $$
BEGIN
    EXECUTE format('COMMENT ON COLUMN app.note.subtitle IS %L', app.subtitle_label());
END;
$$;
-- +goose StatementEnd
`...))
	run(t, n.product, "gofmt", "-w", repo, "services/notes/internal/logic/getnotelogic.go")
	run(t, n.product, "just", "generate")
	revision := n.commit(t)
	run(t, n.product, "just", "check-migrations", base)
	n.buildImage(t)
	d := delivery{path: l.scratch + "/release", revision: revision, image: n.manifest(t, revision), runtime: l.migrationRuntime(t)}
	d.hash = run(t, n.product, "just", "migration-bundle", "notes/notes", d.image, d.path)
	if d.hash != fmt.Sprintf("sha256:%x", sha256.Sum256(read(t, d.path+"/manifest.json"))) {
		t.Fatal("missing manifest identity")
	}
	return &n, d
}

func (l *lab) manifest(t *testing.T, revision string) string {
	t.Helper()
	if docker(t, "image", "inspect", "--format", `{{index .Config.Labels "org.opencontainers.image.revision"}}`, l.app) != revision+"-local" {
		t.Fatal("image revision differs from generated product")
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
	for _, name := range []string{"modified", "missing", "extra", "verification", "binary"} {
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
	if got := l.psql(t, "notes", "SELECT count(*) FROM migrations.release_file;"); got != "2" {
		t.Fatal("invalid bundle changed admission ledger")
	}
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

func (l *lab) upgrade(t *testing.T) {
	next, d := l.successor(t)
	if !t.Run("bundle", func(t *testing.T) { l.rejectDelivery(t, d) }) {
		return
	}
	for _, name := range []string{"TestDDLTimeout", "TestLostLock"} {
		if !t.Run(name, func(t *testing.T) {
			job := l.prepareJob(t, d)
			observer := l.startProbe(t, name)
			waitLog(t, observer, "table held")
			docker(t, "start", job)
			got := expectExit(t, job, 1)
			var state struct{ StartedAt, FinishedAt time.Time }
			check(t, json.Unmarshal([]byte(docker(t, "inspect", "--format", "{{json .State}}", job)), &state))
			runtime := state.FinishedAt.Sub(state.StartedAt)
			if runtime <= 0 || runtime > 35*time.Second || got != "migration_failed" && got != "migration_session" {
				t.Fatal("DDL failure missing or outside job deadline")
			}
			result(t, observer, name)
		}) {
			return
		}
	}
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
		old := l.another(t, "8085", false)
		l.probe(t, "TestReturn")
		stop(t, old)
	})
	t.Run("history", func(t *testing.T) {
		for _, change := range []struct{ apply, restore string }{
			{"UPDATE migrations.goose_db_version SET is_applied=false WHERE version_id=2", "UPDATE migrations.goose_db_version SET is_applied=true WHERE version_id=2"},
			{"UPDATE migrations.goose_db_version SET version_id=9 WHERE version_id=1", "UPDATE migrations.goose_db_version SET version_id=1 WHERE version_id=9"},
			{"INSERT INTO migrations.goose_db_version(version_id,is_applied) VALUES(3,true)", "DELETE FROM migrations.goose_db_version WHERE id=(SELECT max(id) FROM migrations.goose_db_version)"},
			{"ALTER TABLE migrations.goose_db_version RENAME TO missing", "ALTER TABLE migrations.missing RENAME TO goose_db_version"},
		} {
			l.psql(t, "notes", change.apply+";")
			got := expectExit(t, l.releaseJob(t, d), 1)
			l.psql(t, "notes", change.restore+";")
			if got != "migration_history" {
				t.Fatal("corrupt migration prefix did not block release")
			}
		}
		if expectExit(t, l.releaseJob(t, d), 0) != "applied=0" {
			t.Fatal("repaired history was not accepted")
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
		base := run(t, next.product, "git", "rev-parse", "HEAD")
		file := next.product + "/services/notes/migrations/00001_notes.sql"
		write(t, file, append(read(t, file), '\n'))
		next.commit(t)
		cmd := exec.CommandContext(t.Context(), "just", "check-migrations", base)
		cmd.Dir = next.product
		if out, err := cmd.CombinedOutput(); err == nil || !bytes.Contains(out, []byte("applied migration inputs changed")) {
			t.Fatal("changed SQL did not stop comparison")
		}
	})
	t.Run("faults", func(t *testing.T) { l.rehearseFailures(t, d) })
}

func (l *lab) rehearseFailures(t *testing.T, d delivery) {
	dir := l.product + "/services/notes/migrations"
	file := filepath.Join(dir, "00003_subtitle.sql")
	write(t, file, read(t, d.path+"/services/notes/migrations/00003_subtitle.sql"))
	l.migrate(t, "applied=0")
	contents := read(t, file)
	write(t, file, append(contents, '\n'))
	l.migrate(t, "migration_history")
	write(t, file, contents)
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
	l.assertDB(t, `SELECT indisvalid AND indisready AND NOT indisunique AND pg_get_expr(indpred,indrelid) LIKE '%a;b%'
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
	l.assertDB(t, `SELECT NOT indisvalid AND indisunique AND (SELECT max(version_id)=5 FROM migrations.goose_db_version)
   FROM pg_index WHERE indexrelid='app.idx_duplicated'::regclass`)
	l.migrate(t, "migration_history")
	l.psql(t, "notes", "DROP INDEX CONCURRENTLY app.idx_duplicated;")
	l.psql(t, "notes", "DELETE FROM app.marker WHERE ctid=(SELECT ctid FROM app.marker LIMIT 1);")
	l.migrate(t, "applied=1")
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
