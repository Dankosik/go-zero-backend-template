package main

import (
	"errors"
	"io/fs"
	"os"
	"slices"
	"testing"
)

func TestMigrationInput(t *testing.T) {
	for _, valid := range []string{
		"-- +goose Up\nCREATE TABLE app.example (id bigint);\n",
		"-- +goose Up\nUPDATE app.example SET title = CASE\n WHEN title = '' THEN 'n/a' ELSE title\n END;\n",
		"-- note\n-- +goose Up\nSELECT 1;\n-- +goose Down\nSELECT 2;\n",
		"-- +goose Up\n-- +goose StatementBegin\nSELECT 1;\n-- +goose StatementEnd\n",
	} {
		if index, ok := validateUp([]byte(valid)); !ok || index != "" {
			t.Fatal("valid ordinary migration rejected")
		}
	}
	const concurrent = "-- +goose NO TRANSACTION\n-- +goose Up\n"
	if index, ok := validateUp([]byte(concurrent + "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS by_id ON app.example(id);")); !ok || index != "app.by_id" {
		t.Fatal("missing pending-index identity")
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
		"-- +goose Up\nSELECT 1;\nABORT;",
		"-- +goose Up\n\n-- +goose Down\nSELECT 1;",
		concurrent + "CREATE INDEX by_id ON app.example(id);",
		concurrent + "CREATE INDEX CONCURRENTLY by_id ON app.example(id);\nSELECT 1;",
		concurrent + "CREATE INDEX CONCURRENTLY by_id ON other.example(id);",
	} {
		if _, ok := validateUp([]byte(invalid)); ok {
			t.Error("accepted unsafe or empty migration")
		}
	}
}

func TestMigrationVersions(t *testing.T) {
	t.Chdir(t.TempDir())
	const dir = "services/ledger/migrations/"
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	write := func(name, contents string) {
		t.Helper()
		if err := os.WriteFile(dir+name, []byte(contents), 0644); err != nil {
			t.Fatal(err)
		}
	}
	reject := func(name string) {
		t.Helper()
		if _, _, err := migrationFiles("ledger"); !errors.Is(err, errSources) {
			t.Fatalf("expected migration_sources for %s, got %v", name, err)
		}
	}
	reject("empty directory")
	const first = "-- +goose Up\nSELECT 1;\n"
	const second = "-- +goose Up\nSELECT 2;\n"
	write("00002_two.sql", second)
	write("00001_one.sql", first)
	files, ordered, err := migrationFiles("ledger")
	want := []source{
		{1, "00001_one.sql", "sha256:b8b6e57be9b7245d97c4cd5cb483e27984439516eca0777bf189ef204c44bf51"},
		{2, "00002_two.sql", "sha256:0f96af4144cd406998e2c38184095ddb8c1d5b6ff4c5d8b558df7722a85647a7"},
	}
	if err != nil || !slices.Equal(ordered, want) {
		t.Fatalf("expected ordered SQL with original digests, got %v, %v", ordered, err)
	}
	write("00001_one.sql", second)
	for name, body := range map[string]string{"00001_one.sql": first, "00002_two.sql": second} {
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
