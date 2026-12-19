package main

import (
	"testing"
	"testing/fstest"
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
	files := fstest.MapFS{"00002_two.sql": {}, "00001_one.sql": {}}
	ordered, err := catalog(files)
	if err != nil || len(ordered) != 2 || ordered[0].Version != 1 || ordered[1].Version != 2 {
		t.Fatal("expected ordered SQL")
	}
	for _, extra := range []string{"00001_different.sql", "00000_zero.sql", "1_alias.sql", "00003_comment.SQL", "readme"} {
		files[extra] = &fstest.MapFile{}
		if _, err := catalog(files); err == nil {
			t.Errorf("accepted %q", extra)
		}
		delete(files, extra)
	}
}
