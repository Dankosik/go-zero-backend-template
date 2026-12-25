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

type servicePostgresYAML struct {
	Address      string `yaml:"Address"`
	Database     string `yaml:"Database"`
	User         string `yaml:"User"`
	PasswordFile string `yaml:"PasswordFile"`
	CAFile       string `yaml:"CAFile,omitempty"`
	MaxConns     int32  `yaml:"MaxConns"`
}

type notesCacheYAML struct {
	Address      string `yaml:"Address"`
	User         string `yaml:"User"`
	PasswordFile string `yaml:"PasswordFile"`
	CAFile       string `yaml:"CAFile,omitempty"`
	MaxConns     int    `yaml:"MaxConns"`
}

type notesYAMLConfig struct {
	Profile         string               `yaml:"Profile"`
	ListenOn        string               `yaml:"ListenOn"`
	TimeoutMillis   int64                `yaml:"TimeoutMillis"`
	MaxConcurrent   int                  `yaml:"MaxConcurrent"`
	MaxBytes        int64                `yaml:"MaxBytes"`
	Postgres        *servicePostgresYAML `yaml:"Postgres,omitempty"`
	Cache           *notesCacheYAML      `yaml:"Cache,omitempty"`
	TrustedClock    bool                 `yaml:"TrustedClock,omitempty"`
	ImmutableSource bool                 `yaml:"ImmutableSource,omitempty"`
}

func readNotesConfig(t *testing.T, path string) notesYAMLConfig {
	t.Helper()
	var cfg notesYAMLConfig
	unmarshalStrictYAML(t, read(t, path), &cfg)
	return cfg
}

func writeNotesConfig(t *testing.T, path string, cfg notesYAMLConfig) {
	t.Helper()
	data, err := yaml.Marshal(cfg)
	check(t, err)
	write(t, path, data)
}

func rewriteProduct(t *testing.T, dir string, moves ...pathRewrite) {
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
	l.configPath = l.checkout + "/examples/notes/etc/notes.yaml"
	if c.Postgres && c.Cache {
		return
	}
	cfg := readNotesConfig(t, l.configPath)
	if !c.Postgres {
		cfg.Postgres = nil
		cfg.ImmutableSource = true
	}
	if !c.Cache {
		cfg.Cache = nil
		cfg.TrustedClock = false
	}
	l.configPath = l.scratch + "/notes.yaml"
	writeNotesConfig(t, l.configPath, cfg)
}
