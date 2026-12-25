//go:build integration

package adoption_test

import (
	"bytes"
	"errors"
	"io"
	"os"
	"testing"

	"go.yaml.in/yaml/v3"
)

func unmarshalStrictYAML(t *testing.T, data []byte, target any) {
	t.Helper()
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	check(t, dec.Decode(target))
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		t.Fatalf("unexpected trailing YAML document: %v", err)
	}
}

func rewriteProduct(t *testing.T, dir string, moves ...string) {
	t.Helper()
	rewriteProductModule(t, dir, "example.org/acme", moves...)
}

func (l *lab) prepare(t *testing.T) {
	t.Helper()
	for _, path := range []string{"go.mod", "go.sum", "deploy/postgres.sql", "deploy/valkey.conf"} {
		write(t, l.checkout+"/"+path, read(t, l.root+"/"+path))
	}
	for _, dir := range []string{"internal/platform", "examples/notes"} {
		check(t, os.CopyFS(l.checkout+"/"+dir, os.DirFS(l.root+"/"+dir)))
	}
	const notes = "/examples/notes"
	check(t, os.Remove(l.checkout+notes+"/migrations/00003_subtitle.sql"))
	write(t, l.checkout+notes+"/verify.sql", []byte("SELECT has_column_privilege('notes_app','app.note','title','SELECT');"))
	run(t, l.checkout, "git", "init", "-q", "-b", "main")
	l.commit(t)
	l.app = l.scratch + "/notes"
	l.compile(t, l.checkout, l.app, "build", "-tags=integration", "./examples/notes/integration")
	l.compile(t, l.checkout, l.scratch+"/migrate", "build", "./examples/notes/cmd/migrate")
	check(t, os.CopyFS(l.checkout+notes+"/internal/notes", os.DirFS(l.checkout+notes+"/integration/testdata/notes")))
	l.compile(t, l.checkout, l.scratch+"/repository", "test", "-c", "-tags=integration", "./examples/notes/internal/notes")
	l.prepareCase(t)
}

func (l *lab) configure(t *testing.T, c composition) {
	t.Helper()
	l.secrets(t, "notes", c)
	write(t, l.scratch+"/notes_app/access", []byte("allow"))
	l.config = l.checkout + "/examples/notes/etc/notes.yaml"
	if c.Postgres && c.Cache {
		return
	}
	var cfg map[string]any
	unmarshalStrictYAML(t, read(t, l.config), &cfg)
	if !c.Postgres {
		delete(cfg, "Postgres")
		cfg["ImmutableSource"] = true
	}
	if !c.Cache {
		delete(cfg, "Cache")
		delete(cfg, "TrustedClock")
	}
	data, err := yaml.Marshal(cfg)
	check(t, err)
	l.config = l.scratch + "/notes.yaml"
	write(t, l.config, data)
}
