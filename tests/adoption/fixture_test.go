//go:build integration

package adoption_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v2"
)

func rewriteProduct(t *testing.T, dir string, moves ...string) {
	t.Helper()
	run(t, dir, "go", "mod", "edit", "-module=example.org/acme")
	paths := strings.NewReplacer(append(moves, "example.com/backend", "example.org/acme")...)
	check(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || entry.Name() == "go.mod" || entry.Name() == "go.sum" {
			return err
		}
		src := string(read(t, path))
		if updated := paths.Replace(src); updated != src {
			write(t, path, []byte(updated))
		}
		return nil
	}))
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
	l.compile(t, l.root, l.scratch+"/case", "test", "-c", "-tags=integration", "./tests/integration/testdata/probe")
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
	check(t, yaml.UnmarshalStrict(read(t, l.config), &cfg))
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

func (l *lab) standalone(t *testing.T) {
	t.Helper()
	l.compile(t, l.root, l.scratch+"/standalone", "build", "./examples/standalone/cmd/standalone")
	write(t, l.scratch+"/standalone.yaml", read(t, l.root+"/examples/standalone/etc/standalone.yaml"))
	id := l.start(t, "65532:65532", "/app", []string{
		"--mount", bind(l.scratch+"/standalone", "/app"),
		"--mount", bind(l.scratch+"/standalone.yaml", "/config/service.yaml"),
	}, l.runtime, "-f", "/config/service.yaml")
	l.probe(t, "TestStandalone")
	stop(t, id)
}
