package migrate

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestMigrationInput(t *testing.T) {
	for _, valid := range []string{
		"-- +goose Up\nCREATE TABLE app.example (id bigint);\n",
		"-- +goose Up\nUPDATE app.example SET title = CASE\n WHEN title = '' THEN 'n/a' ELSE title\n END;\n",
		"-- note\n-- +goose Up\nSELECT 1;\n-- +goose Down\nSELECT 2;\n",
		"-- +goose Up\n-- +goose StatementBegin\nSELECT 1;\n-- +goose StatementEnd\n",
		"-- +goose Up\n-- +goose StatementBegin\nCREATE FUNCTION app.f() RETURNS int LANGUAGE plpgsql AS $fn$\nBEGIN RETURN 1; END;\n$fn$;\n-- +goose StatementEnd\n",
		"-- +goose Up\n-- +goose StatementBegin\nDO $$ BEGIN PERFORM 1; END; $$;\n-- +goose StatementEnd\n",
		"-- +goose Up\nSELECT 'a''b; COMMIT; /*';\n",
		"-- +goose Up\nSELECT E'it\\'s; END;' AS \"a; BEGIN;\";\n",
		"-- +goose Up\nSELECT 1; -- not SQL; COMMIT;\n",
		"-- +goose Up\r\nSELECT 1;\r\n-- +goose Down\r\nSELECT '/*';\r\n",
		"-- +goose Up\nSELECT U&'BEGIN\\003B';\n",
		"-- +goose Up\nCREATE TABLE app.t (lock_anchor boolean GENERATED ALWAYS AS (true) VIRTUAL);\n",
		"-- +goose Up\nSET LOCAL lock_timeout = '1s';\nSELECT 1;\n",
		"-- +goose Up\nPREPARE p AS SELECT 1;\n",
	} {
		if index, ok := validateUp([]byte(valid)); !ok || index != "" {
			t.Errorf("valid ordinary migration rejected: %q", valid)
		}
	}
	const concurrent = "-- +goose NO TRANSACTION\n-- +goose Up\n"
	for _, valid := range []string{
		"CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS by_id ON app.example(id);",
		"CREATE INDEX CONCURRENTLY by_id ON app.example(id) WHERE title <> 'a;b';",
		"CREATE INDEX CONCURRENTLY \"by_id\" ON \"app\".\"example\"(id);",
		"CREATE INDEX CONCURRENTLY BY_ID ON APP.EXAMPLE(id);",
	} {
		if index, ok := validateUp([]byte(concurrent + valid)); !ok || index != `"app"."by_id"` {
			t.Errorf("missing pending-index identity for %q: got %q, %v", valid, index, ok)
		}
	}
	if index, ok := validateUp([]byte(concurrent + `CREATE INDEX CONCURRENTLY "By_ID" ON app.example(id);`)); !ok || index != `"app"."By_ID"` {
		t.Errorf("quoted mixed-case pending-index identity = %q, %v", index, ok)
	}
	if index, ok := validateUp([]byte(concurrent + `CREATE INDEX CONCURRENTLY "select" ON app.example(id);`)); !ok || index != `"app"."select"` {
		t.Errorf("reserved-keyword pending-index identity = %q, %v", index, ok)
	}
	if index, ok := validateUp([]byte(concurrent + "CREATE INDEX CONCURRENTLY " + strings.Repeat("a", 64) + " ON app.example(id);")); !ok || index != `"app"."`+strings.Repeat("a", 63)+`"` {
		t.Errorf("truncated pending-index identity = %q, %v", index, ok)
	}
	for _, invalid := range []string{
		"-- +goose Up\n-- nothing",
		"  -- +goose Up\nSELECT 1;",
		"-- +goose Up\n-- +goose eNvSuB ON\nSELECT 1;",
		"-- +goose Up\n-- +goose StatementEnd\nSELECT 1;",
		"-- +goose Up\n-- +goose StatementBegin\nSELECT 1;",
		"-- +goose Up\nSELECT 1; -- marker\nCoMmIt;\nSELECT 2;",
		"-- +goose Up\nSELECT 1; -- +goose Down\nCOMMIT;",
		"-- +goose Up\nSTART TRANSACTION;\nSELECT 1;",
		"-- +goose Up\nSELECT 1;\nEND;",
		"-- +goose Up\nSELECT 1;\nROLLBACK;",
		"-- +goose Up\nSELECT 1;\nABORT;",
		"-- +goose Up\nSELECT 1; START -- note\nTRANSACTION;",
		"-- +goose Up\nSELECT 1; -- note\rCOMMIT;",
		"-- +goose Up\nSELECT 'unfinished;",
		"-- +goose Up\n/* ok */ BEGIN;",
		"-- +goose Up\n/* BEGIN; */ SELECT 1;\n",
		"-- +goose Up\n/* outer /* inner */ */ SELECT 1;\n",
		"-- +goose Up\nSELECT 1; /* trailing */\n",
		"-- +goose Up\nSELECT 1;\n/* trailing comment */\n",
		"-- +goose Up\n/*\nnote;\n*/\nSELECT 1;\n",
		"-- +goose Up\nSELECT 1;\n-- +goose Down\n/* note */ SELECT 1;\n",
		"-- +goose Up\n/* unclosed SELECT 1;",
		"-- +goose Up\nSELECT 1;\n-- +goose Down\n/* unclosed",
		"-- +goose Up\nSELECT 1;\n-- +goose Down\nSELECT 'unfinished;",
		"-- +goose Up\nSELECT 1; /* note */ COMMIT;",
		"-- +goose Up\nSELECT '/*'; COMMIT;",
		"-- +goose Up\nSELECT $bad$; COMMIT; $other$;",
		"-- +goose Up\nSELECT foo$tag$; COMMIT; SELECT foo$tag$;",
		"-- +goose Up\n-- +goose StatementBegin\nSELECT 1; COMMIT;\n-- +goose StatementEnd",
		"-- +goose Up\n-- +goose StatementBegin\nSELECT 1\n-- +goose StatementEnd\nCOMMIT;",
		"-- +goose Up\n-- +goose StatementBegin\nDO $$ BEGIN PERFORM 1; END; $$;\n-- +goose StatementEnd\nBEGIN;",
		"-- +goose Up\nSET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE;",
		"-- +goose Up\nSET TRANSACTION ISOLATION LEVEL SERIALIZABLE;",
		"-- +goose Up\nSET LOCAL transaction_isolation = 'serializable';",
		"-- +goose Up\nSET SESSION transaction_read_only = on;",
		"-- +goose Up\nSET default_transaction_deferrable = on;",
		"-- +goose Up\nSET \"transaction_isolation\" = 'serializable';",
		"-- +goose Up\nSET U&\"transaction_\\0069solation\" = 'serializable';",
		"-- +goose Up\nRESET transaction_isolation;",
		"-- +goose Up\nRESET ALL;",
		"-- +goose Up\nSAVEPOINT sp1;",
		"-- +goose Up\nRELEASE SAVEPOINT sp1;",
		"-- +goose Up\nPREPARE TRANSACTION 'gid';",
		"-- +goose Up\nCOMMIT PREPARED 'gid';",
		"-- +goose Up\nROLLBACK PREPARED 'gid';",
		"-- +goose Up\nCREATE SCHEMA app CREATE INDEX CONCURRENTLY by_id ON app.example(id);",
		"-- +goose Up\nSELECT 1;\x00COMMIT;",
		"-- +goose Up\nSELECT 1",
		"-- +goose Up\n;",
		"-- +goose Up\nCREATE INDEX CONCURRENTLY by_id ON app.example(id);",
		"-- +goose Up\nCREATE UNIQUE INDEX CONCURRENTLY by_id ON app.example(id);",
		"-- +goose Up\nDROP INDEX CONCURRENTLY app.by_id;",
		"-- +goose Up\nREINDEX INDEX CONCURRENTLY app.by_id;",
		"-- +goose Up\nDROP INDEX app.by_id;",
		"-- +goose Up\nREINDEX INDEX app.by_id;",
		"-- +goose Up\n\n-- +goose Down\nSELECT 1;",
		concurrent + "CREATE INDEX by_id ON app.example(id);",
		concurrent + "DROP INDEX CONCURRENTLY app.by_id;",
		concurrent + "REINDEX INDEX CONCURRENTLY app.by_id;",
		concurrent + "CREATE INDEX CONCURRENTLY by_id ON app.example(id) WHERE title <> 'a;b'; SELECT 2;",
		concurrent + "CREATE INDEX CONCURRENTLY by_id ON app.example(id);\nSELECT 1;",
		concurrent + "CREATE INDEX CONCURRENTLY by_id ON other.example(id);",
		concurrent + "CREATE INDEX CONCURRENTLY ON app.example(id);",
		concurrent + "CREATE INDEX CONCURRENTLY by_id ON cat.app.example(id);",
		concurrent + "CREATE INDEX CONCURRENTLY by_id ON app.example(id)",
		concurrent + "CREATE INDEX CONCURRENTLY by_id ON app.example(id); /* note */\n",
	} {
		if _, ok := validateUp([]byte(invalid)); ok {
			t.Errorf("accepted unsafe or empty migration: %q", invalid)
		}
	}
}

func TestMigrationVersions(t *testing.T) {
	t.Chdir(t.TempDir())
	const dir = "migrations/"
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(name, contents string) {
		t.Helper()
		if err := os.WriteFile(dir+name, []byte(contents), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	reject := func(name string) {
		t.Helper()
		if _, _, err := migrationFiles(dir); !errors.Is(err, errSources) {
			t.Fatalf("expected migration_sources for %s, got %v", name, err)
		}
	}
	reject("empty directory")
	const first = "-- +goose Up\nSELECT 1;\n"
	const second = "-- +goose Up\nSELECT 2;\n"
	write("00002_one.sql", second)
	write("00001_one.sql", first)
	files, ordered, err := migrationFiles(dir)
	want := []Source{
		{1, "00001_one.sql", "sha256:b8b6e57be9b7245d97c4cd5cb483e27984439516eca0777bf189ef204c44bf51"},
		{2, "00002_one.sql", "sha256:0f96af4144cd406998e2c38184095ddb8c1d5b6ff4c5d8b558df7722a85647a7"},
	}
	if err != nil || !slices.Equal(ordered, want) {
		t.Fatalf("expected ordered SQL with original digests, got %v, %v", ordered, err)
	}
	write("00001_one.sql", second)
	for name, body := range map[string]string{"00001_one.sql": first, "00002_one.sql": second} {
		got, err := fs.ReadFile(files, name)
		if err != nil || string(got) != body {
			t.Fatalf("migration snapshot changed for %s", name)
		}
	}
	for _, extra := range []string{"00001_different.sql", "00000_zero.sql", "1_alias.sql", "3_alias.sql", "00003_comment.SQL", "readme"} {
		write(extra, first)
		reject(extra)
		if err := os.Remove(dir + extra); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("00001_one.sql", dir+"00003_link.sql"); err != nil {
		t.Fatal(err)
	}
	reject("linked SQL")
}

func TestCheckInputs(t *testing.T) {
	t.Parallel()
	const valid = "-- +goose Up\nSELECT 1;\n"
	const invalid = "-- +goose Up\nCOMMIT;\n"

	if err := checkInputs(strings.NewReader(valid), nil); err != nil {
		t.Fatalf("stdin valid: %v", err)
	}
	if err := checkInputs(strings.NewReader(invalid), nil); !errors.Is(err, errSources) {
		t.Fatalf("stdin invalid: got %v, want %v", err, errSources)
	}

	dir := t.TempDir()
	first := filepath.Join(dir, "00001_first.sql")
	second := filepath.Join(dir, "00002_second.sql")
	bad := filepath.Join(dir, "00003_bad.sql")
	for name, body := range map[string]string{first: valid, second: valid, bad: invalid} {
		if err := os.WriteFile(name, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	if err := checkInputs(strings.NewReader(""), []string{first, second}); err != nil {
		t.Fatalf("batch valid: %v", err)
	}
	if err := checkInputs(strings.NewReader(""), []string{first, bad}); !errors.Is(err, errSources) || !strings.Contains(err.Error(), bad) {
		t.Fatalf("batch invalid: got %v, want %v mentioning %s", err, errSources, bad)
	}
	missing := filepath.Join(dir, "missing.sql")
	if err := checkInputs(strings.NewReader(""), []string{missing}); !errors.Is(err, errSources) {
		t.Fatalf("batch missing: got %v, want %v", err, errSources)
	}
}
