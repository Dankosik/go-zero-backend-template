//go:build data

package integration_test

import (
	"bytes"
	"encoding/json/v2"
	"os"
	"os/exec"
	"testing"

	"gopkg.in/yaml.v2"
)

func (l *lab) prepare(t *testing.T) {
	t.Helper()
	for _, path := range []string{"go.mod", "go.sum", ".gitignore", ".dockerignore", "dev/images.sh", "dev/smoke.sh", "dev/migrations.py", "deploy/compose.yaml", "deploy/postgres.sql", "deploy/valkey.conf"} {
		write(t, l.checkout+"/"+path, read(t, l.root+"/"+path))
	}
	for _, dir := range []string{"build", "dev/repo", "dev/migrate", "dev/internal", "internal/platform", "internal/probe", "services/standalone"} {
		check(t, os.CopyFS(l.checkout+"/"+dir, os.DirFS(l.root+"/"+dir)))
	}
	check(t, os.CopyFS(l.checkout+"/services/notes", os.DirFS(l.root+"/tests/adoption/testdata/notes/services/notes")))
	for _, file := range []string{"migrations/00003_subtitle.sql", "verify.sql"} {
		check(t, os.Remove(l.checkout+"/services/notes/"+file))
	}
	run(t, l.checkout, "git", "init", "-q", "-b", "main")
	l.commit(t)
	l.buildImage(t)
	l.compile(t, l.root, l.scratch+"/migrate", "build", "./dev/migrate")
	l.compile(t, l.root, l.scratch+"/repository", "test", "-c", "-tags=data", "./tests/adoption/testdata/notes/services/notes/cmd/notes")
	l.compile(t, l.root, l.scratch+"/case", "test", "-c", "-tags=data", "./tests/integration/probe")
}

func (l *lab) configure(t *testing.T, c composition) {
	t.Helper()
	l.secrets(t, "notes", c)
	write(t, l.scratch+"/notes_app/access", []byte("allow"))
	l.config = l.checkout + "/services/notes/etc/notes.yaml"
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
	image, output := l.smokeImage(t, "standalone")
	if image == l.app || bytes.Contains(output, []byte("isolated PostgreSQL")) || bytes.Contains(output, []byte("isolated Valkey")) {
		t.Fatal("expected a distinct stateless command without stores")
	}
	const id = "standalone/standalone"
	snapshot := t.TempDir() + "/snapshot"
	run(t, l.checkout, "go", "run", "./dev/repo", "contexts", snapshot, "linux/"+l.arch, id)
	const record = "/images/" + id + "/image.json"
	write(t, snapshot+record, read(t, l.checkout+"/out/local"+record))
	swapped, err := json.Marshal(map[string]string{id: l.app})
	check(t, err)
	write(t, snapshot+"/refs.json", swapped)
	cmd := exec.CommandContext(t.Context(), "go", "test", "-count=1", "-tags=smoke", "-run", "^TestContainers$", "-v", "./dev/internal/probe")
	cmd.Dir = l.checkout
	cmd.Env = append(cmd.Environ(), "SMOKE_ACTION=smoke", "SMOKE_TARGET="+id, "SMOKE_SNAPSHOT="+snapshot)
	out, err := cmd.CombinedOutput()
	if err == nil || !bytes.Contains(out, []byte(id+" local image reference mismatch")) || bytes.Contains(out, []byte(id+"/isolated")) {
		t.Fatal("swapped local image reference did not stop startup")
	}
}
