package migrate

import (
	"encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"slices"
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
	noBase := Options{Dir: o.Dir, Extension: o.Extension}
	if _, _, err := noBase.admit(Profile{}, nil); !errors.Is(err, ErrBundle) {
		t.Fatal("extension check accepted without base VerifyFile")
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
	if err := os.Remove(filepath.Join(dir, "manifest.json")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "missing.json"), filepath.Join(dir, "manifest.json")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := o.admit(Profile{}, nil); !errors.Is(err, ErrBundle) {
		t.Fatal("dangling manifest symlink accepted in local mode")
	}
}

func TestManifestRejectsSymlinksAndNonRegularFiles(t *testing.T) {
	dir := t.TempDir()
	realSQL := filepath.Join(dir, "real.sql")
	if err := os.WriteFile(realSQL, []byte("SELECT true;"), 0o600); err != nil {
		t.Fatal(err)
	}
	linkSQL := filepath.Join(dir, "verify.sql")
	if err := os.Symlink(realSQL, linkSQL); err != nil {
		t.Fatal(err)
	}
	o := Options{Dir: filepath.Join(dir, "migrations"), VerifyFile: linkSQL}
	if _, _, err := o.admit(Profile{}, nil); !errors.Is(err, ErrBundle) {
		t.Fatal("symlink verify.sql accepted")
	}
	emptySQL := filepath.Join(dir, "empty.sql")
	if err := os.WriteFile(emptySQL, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	o.VerifyFile = emptySQL
	if _, _, err := o.admit(Profile{}, nil); !errors.Is(err, ErrBundle) {
		t.Fatal("empty verify.sql accepted")
	}
	o.VerifyFile = dir
	if _, _, err := o.admit(Profile{}, nil); !errors.Is(err, ErrBundle) {
		t.Fatal("directory verify.sql accepted")
	}
	o.VerifyFile = realSQL + string(os.PathSeparator)
	if _, _, err := o.admit(Profile{}, nil); !errors.Is(err, ErrBundle) {
		t.Fatal("trailing separator verify.sql accepted")
	}

	releaseDir := t.TempDir()
	verifyPath := filepath.Join(releaseDir, "verify.sql")
	sqlBytes := []byte("SELECT true;")
	if err := os.WriteFile(verifyPath, sqlBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	binary, err := executableDigest()
	if err != nil {
		t.Fatal(err)
	}
	m := manifest{
		Owner: "example", Target: "example/migrate", Revision: strings.Repeat("a", 40),
		Image: digest([]byte("image")), Binary: binary, Check: digest(sqlBytes),
	}
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	realManifest := filepath.Join(releaseDir, "real-manifest.json")
	if err := os.WriteFile(realManifest, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(realManifest, filepath.Join(releaseDir, "manifest.json")); err != nil {
		t.Fatal(err)
	}
	relOpts := Options{
		Owner:      "example",
		Dir:        filepath.Join(releaseDir, "migrations"),
		VerifyFile: verifyPath,
		Release:    &Release{Image: m.Image, Revision: m.Revision, Manifest: digest(data)},
	}
	if _, _, err := relOpts.admit(Profile{}, nil); !errors.Is(err, ErrBundle) {
		t.Fatal("symlink manifest.json accepted in release mode")
	}
}

func TestReleaseAdmissionRejectsTamperedDelivery(t *testing.T) {
	binary, err := executableDigest()
	if err != nil {
		t.Fatal(err)
	}
	baseDir := t.TempDir()
	migDir := filepath.Join(baseDir, "migrations")
	if err := os.MkdirAll(migDir, 0o700); err != nil {
		t.Fatal(err)
	}
	write := func(path string, data []byte) {
		t.Helper()
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, file := range []struct{ name, sql string }{
		{"00001_init.sql", "-- +goose Up\nSELECT 1;\n"},
		{"00002_edits.sql", "-- +goose Up\nSELECT 2;\n"},
		{"00003_subtitle.sql", "-- +goose Up\nSELECT 3;\n"},
	} {
		write(filepath.Join(migDir, file.name), []byte(file.sql))
	}
	verifySQL := []byte("SELECT true;")
	write(filepath.Join(baseDir, "verify.sql"), verifySQL)

	base := Options{
		Owner:      "notes",
		Roles:      []string{"app"},
		Dir:        migDir,
		VerifyFile: filepath.Join(baseDir, "verify.sql"),
	}
	plan, err := base.Plan()
	if err != nil {
		t.Fatal(err)
	}
	_, sources, err := base.sources()
	if err != nil {
		t.Fatal(err)
	}
	m := manifest{
		Profile:  plan,
		Owner:    base.Owner,
		Target:   "notes/notes",
		Revision: strings.Repeat("a", 40),
		Image:    digest([]byte("image")),
		Binary:   binary,
		Check:    digest(verifySQL),
		Files:    sources,
	}
	manifestBytes, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	write(filepath.Join(baseDir, "manifest.json"), manifestBytes)
	base.Release = &Release{
		Image:    m.Image,
		Revision: m.Revision,
		Manifest: digest(manifestBytes),
	}
	if _, queries, err := base.admit(plan, sources); err != nil || len(queries) != 1 {
		t.Fatalf("valid release bundle rejected: queries=%v err=%v", queries, err)
	}

	copyBundle := func(t *testing.T) (string, Options) {
		t.Helper()
		dir := t.TempDir()
		if err := os.CopyFS(dir, os.DirFS(baseDir)); err != nil {
			t.Fatal(err)
		}
		rel := *base.Release
		return dir, Options{
			Owner:      base.Owner,
			Roles:      slices.Clone(base.Roles),
			Dir:        filepath.Join(dir, "migrations"),
			VerifyFile: filepath.Join(dir, "verify.sql"),
			Release:    &rel,
		}
	}

	cases := []struct {
		name   string
		tamper func(t *testing.T, dir string, o *Options)
	}{
		{
			name: "wrong_image",
			tamper: func(_ *testing.T, _ string, o *Options) {
				o.Release.Image = "sha256:" + strings.Repeat("a", 64)
			},
		},
		{
			name: "wrong_revision",
			tamper: func(_ *testing.T, _ string, o *Options) {
				o.Release.Revision = strings.Repeat("b", 40)
			},
		},
		{
			name: "wrong_manifest",
			tamper: func(_ *testing.T, _ string, o *Options) {
				o.Release.Manifest = "sha256:" + strings.Repeat("c", 64)
			},
		},
		{
			name: "modified_migration",
			tamper: func(t *testing.T, dir string, _ *Options) {
				path := filepath.Join(dir, "migrations", "00003_subtitle.sql")
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				write(path, append(data, '\n'))
			},
		},
		{
			name: "missing_migration",
			tamper: func(t *testing.T, dir string, _ *Options) {
				if err := os.Remove(filepath.Join(dir, "migrations", "00003_subtitle.sql")); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "extra_migration",
			tamper: func(_ *testing.T, dir string, _ *Options) {
				write(filepath.Join(dir, "migrations", "00004_extra.sql"), []byte("-- +goose Up\nSELECT 4;\n"))
			},
		},
		{
			name: "reordered_manifest",
			tamper: func(t *testing.T, dir string, o *Options) {
				reordered := m
				reordered.Files = slices.Clone(m.Files)
				slices.Reverse(reordered.Files)
				data, err := json.Marshal(reordered)
				if err != nil {
					t.Fatal(err)
				}
				write(filepath.Join(dir, "manifest.json"), data)
				o.Release.Manifest = digest(data)
			},
		},
		{
			name: "modified_verification",
			tamper: func(_ *testing.T, dir string, _ *Options) {
				write(filepath.Join(dir, "verify.sql"), []byte("SELECT 1 = 1;"))
			},
		},
		{
			name: "wrong_binary",
			tamper: func(t *testing.T, dir string, o *Options) {
				other := m
				other.Binary = digest([]byte("other-binary"))
				data, err := json.Marshal(other)
				if err != nil {
					t.Fatal(err)
				}
				write(filepath.Join(dir, "manifest.json"), data)
				o.Release.Manifest = digest(data)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir, opts := copyBundle(t)
			tc.tamper(t, dir, &opts)
			_, gotSources, err := opts.sources()
			if err != nil {
				t.Fatalf("unexpected source scan error for %s: %v", tc.name, err)
			}
			if _, _, err := opts.admit(plan, gotSources); !errors.Is(err, ErrBundle) {
				t.Fatalf("%s: admit got %v, want ErrBundle", tc.name, err)
			}
		})
	}
}
