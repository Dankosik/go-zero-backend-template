package migrate

import (
	"encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMigrationRoles(t *testing.T) {
	for _, roles := range [][]string{nil, {"migrator"}, {"worker", "app"}, {"app", "app"}, {"app", "worker", "admin"}} {
		if _, err := (Options{Roles: roles}).Plan(); !errors.Is(err, ErrBundle) {
			t.Errorf("accepted migration roles %q", roles)
		}
	}
}

func TestExtensionSources(t *testing.T) {
	dir := t.TempDir()
	o := Options{Dir: filepath.Join(dir, "migrations"), Extension: filepath.Join(dir, "jobs")}
	extra := filepath.Join(o.Extension, "migrations")
	for _, path := range []string{o.Dir, extra} {
		if err := os.MkdirAll(path, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	write := func(path, name string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(path, name), []byte("-- +goose Up\nSELECT 1;\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(o.Dir, "00001_base.sql")
	write(o.Dir, "00003_later.sql")
	write(extra, "00002_river.sql")
	files, sources, err := o.sources()
	if err != nil || len(files) != 3 || len(sources) != 3 || sources[1].Name != "00002_river.sql" {
		t.Fatalf("unexpected migration order %v: %v", sources, err)
	}
	write(extra, "00003_collision.sql")
	if _, _, err := o.sources(); !errors.Is(err, errSources) {
		t.Fatal("duplicate migration version accepted")
	}
}

func TestExtensionRelease(t *testing.T) {
	dir := t.TempDir()
	o := Options{
		Owner: "example", Dir: filepath.Join(dir, "migrations"),
		VerifyFile: filepath.Join(dir, "verify.sql"), Extension: t.TempDir(),
	}
	extra := filepath.Join(o.Extension, "verify.sql")
	write := func(path string, data []byte) {
		t.Helper()
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	baseSQL, extraSQL := []byte("SELECT true;"), []byte("SELECT 1 = 1;")
	write(o.VerifyFile, baseSQL)
	write(extra, extraSQL)
	binary, err := executableDigest()
	if err != nil {
		t.Fatal(err)
	}
	m := manifest{
		Owner: o.Owner, Target: "example/migrate", Revision: strings.Repeat("a", 40),
		Image: digest([]byte("image")), Binary: binary, Check: digest(baseSQL), ExtensionCheck: digest(extraSQL),
	}
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	write(filepath.Join(dir, "manifest.json"), data)
	o.Release = &Release{Image: m.Image, Revision: m.Revision, Manifest: digest(data)}
	if _, queries, err := o.admit(Profile{}, nil); err != nil || len(queries) != 2 {
		t.Fatalf("expected both checks: %v, %v", queries, err)
	}
	write(extra, baseSQL)
	if _, _, err := o.admit(Profile{}, nil); !errors.Is(err, ErrBundle) {
		t.Fatal("release accepted a substituted extension check")
	}
}

func TestLocalVerification(t *testing.T) {
	dir := t.TempDir()
	o := Options{Dir: filepath.Join(dir, "migrations"), VerifyFile: filepath.Join(dir, "verify.sql")}
	if _, _, err := o.admit(Profile{}, nil); !errors.Is(err, ErrBundle) {
		t.Fatal("missing verification accepted")
	}
	const query = "SELECT true;"
	if err := os.WriteFile(o.VerifyFile, []byte(query), 0o600); err != nil {
		t.Fatal(err)
	}
	if release, check, err := o.admit(Profile{}, nil); err != nil || release != "local" || len(check) != 1 || check[0] != query {
		t.Fatalf("local verification lost: %q, %q, %v", release, check, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := o.admit(Profile{}, nil); !errors.Is(err, ErrBundle) {
		t.Fatal("release accepted in local mode")
	}
}
