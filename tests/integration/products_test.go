//go:build data

package integration_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v2"
)

func (l *lab) checkExport(t *testing.T, c composition) {
	t.Helper()
	var provenance map[string]string
	check(t, json.Unmarshal(read(t, l.product+"/.foundation.json"), &provenance))
	want := map[string]string{"module": "example.org/library", "generator_version": "1", "source_commit": run(t, l.root, "git", "rev-parse", "HEAD")}
	if c.Postgres {
		want["postgres"] = "true"
	}
	if c.Cache {
		want["cache"] = "true"
	}
	if !maps.Equal(provenance, want) {
		t.Fatal("incorrect export provenance")
	}
	var installed struct {
		Version int    `json:"version"`
		Profile string `json:"profile"`
		Files   map[string]struct {
			Owner  string `json:"owner"`
			Mode   string `json:"mode"`
			Digest string `json:"sha256"`
		} `json:"files"`
	}
	check(t, json.Unmarshal(read(t, l.product+"/.foundation-files.json"), &installed))
	if installed.Version != 1 || installed.Profile != "product" {
		t.Fatal("wrong inventory format")
	}
	for path, included := range map[string]bool{
		"dev/postgres.just": c.Postgres, "dev/migrations.py": c.Postgres, "dev/migrate/main.go": c.Postgres, "dev/migrate/history.go": c.Postgres,
		"dev/migrate/main_test.go": c.Postgres, "dev/migrate/manifest.go": c.Postgres, "internal/platform/postgres/pool_test.go": c.Postgres,
		"deploy/postgres.sql": c.Postgres, "internal/platform/postgres/pool.go": c.Postgres,
		"internal/platform/redis/client.go": c.Cache, "internal/platform/redis/client_test.go": c.Cache, "deploy/valkey.conf": c.Cache,
		"dev/generator/project.go": false, "dev/templates/product.md": false, "dev/template.just": false, "dev/product.sh": false,
		"dev/generator/commands.go": true, "dev/repo/main.go": true, "go.mod": true, "go.sum": true,
		"internal/probe/stores.go": true, "internal/probe/request.go": true, "dev/internal/probe/data_test.go": true,
	} {
		if _, ok := installed.Files[path]; ok != included {
			t.Fatalf("incorrect selection of %s", path)
		}
	}
	check(t, fs.WalkDir(os.DirFS(l.product), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == "services" || path == "tests" || path == ".git" || path == ".tools" || path == "dev/migrate" && !c.Postgres ||
			path == "internal/platform/postgres" && !c.Postgres || path == "internal/platform/redis" && !c.Cache {
			return fmt.Errorf("unexpected export path %s", path)
		}
		if d.IsDir() || path == ".foundation-files.json" {
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("non-file in export: %s", path)
		}
		data := read(t, l.product+"/"+path)
		entry := installed.Files[path]
		if entry.Mode != "100644" || !slices.Contains([]string{"provenance", "product", "shared"}, entry.Owner) || entry.Digest != fmt.Sprintf("%x", sha256.Sum256(data)) {
			return fmt.Errorf("invalid distribution entry %s", path)
		}
		for _, token := range []string{"example.com/backend", l.root, l.product, "notes_app", "notes_migrator", "notes_display", "services/notes/", "services/quotes/", "services/rates/", "fee_cents", "fixtureActor"} {
			if bytes.Contains(data, []byte(token)) {
				return fmt.Errorf("template input leaked through %s", path)
			}
		}
		delete(installed.Files, path)
		return nil
	}))
	if len(installed.Files) != 0 {
		t.Fatal("installed file list includes missing files")
	}
	for _, recipe := range []string{"new-project", "verify-product", "migrate", "check-migrations", "migration-bundle", "add-service"} {
		cmd := exec.CommandContext(t.Context(), "just", "--show", recipe)
		cmd.Dir = l.product
		expect := recipe == "add-service" || c.Postgres && (recipe == "migrate" || recipe == "check-migrations" || recipe == "migration-bundle")
		if (cmd.Run() == nil) != expect {
			t.Fatalf("unexpected recipe selection: %s", recipe)
		}
	}
	run(t, l.product, "go", "mod", "tidy", "-diff")
}

func (l *lab) serviceFiles(t *testing.T) map[string][32]byte {
	t.Helper()
	files := map[string][32]byte{}
	check(t, fs.WalkDir(os.DirFS(l.product), "services", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		files[path] = sha256.Sum256(read(t, l.product+"/"+path))
		return nil
	}))
	return files
}

func (l *lab) edit(t *testing.T, file, before, after string) {
	t.Helper()
	path := l.product + "/" + file
	s := string(read(t, path))
	if strings.Count(s, before) != 1 {
		t.Fatalf("expected a single application edit in %s", file)
	}
	write(t, path, []byte(strings.Replace(s, before, after, 1)))
}

func (l *lab) regenerate(t *testing.T) {
	t.Helper()
	l.edit(t, "services/solo/internal/logic/doublelogic.go", "req.Value == nil", "req.Value == nil || *req.Value > 1000")
	const list = "healthy := []probe.Post{"
	l.edit(t, "services/solo/smoke/solo/smoke_test.go", list, list+"\n\t\t{Body: `{\"value\":1001}`, Status: 400, Want: \"invalid_request\"},")
	before := l.serviceFiles(t)
	for range 2 {
		run(t, l.product, "just", "generate")
		if !maps.Equal(before, l.serviceFiles(t)) {
			t.Fatal("regeneration changed installed logic, migrations or bindings")
		}
	}
}

func (l *lab) checkCommands(t *testing.T, c composition) {
	t.Helper()
	output := run(t, l.product, "just", "list-targets", "--json")
	var plan struct {
		Tools   []string `json:"tools"`
		Targets []struct {
			ID      string `json:"id"`
			Package string `json:"package"`
			Kind    string `json:"kind"`
			composition
		} `json:"targets"`
	}
	check(t, json.Unmarshal([]byte(output), &plan))
	tools := []string{"dev/generator", "dev/repo"}
	if c.Postgres {
		tools = append(tools, "dev/migrate")
	}
	if !slices.Equal(plan.Tools, tools) {
		t.Fatal("unexpected installed tool plan")
	}
	expected := map[string]composition{"solo/solo": {}}
	if c != (composition{}) {
		expected["notes/notes"] = c
	}
	for _, target := range plan.Targets {
		want, ok := expected[target.ID]
		owner, command, _ := strings.Cut(target.ID, "/")
		if !ok || target.Kind != "api" || target.composition != want || target.Package != "./services/"+owner+"/cmd/"+command {
			t.Fatalf("wrong plan for %s", target.ID)
		}
		delete(expected, target.ID)
		var cfg map[string]any
		check(t, yaml.UnmarshalStrict(read(t, l.product+"/services/"+owner+"/etc/"+command+".yaml"), &cfg))
		for _, arch := range slices.Compact([]string{"amd64", l.arch}) {
			cmd := exec.CommandContext(t.Context(), "go", "list", "-mod=readonly", "-deps", target.Package)
			cmd.Dir = l.product
			cmd.Env = append(cmd.Environ(), "GOOS=linux", "GOARCH="+arch, "CGO_ENABLED=0")
			deps, err := cmd.Output()
			check(t, err)
			graph := strings.Fields(string(deps))
			for name, expected := range map[string]bool{"Postgres": want.Postgres, "Cache": want.Cache} {
				path := "postgres"
				if name == "Cache" {
					path = "redis"
				}
				if (cfg[name] != nil) != expected || slices.Contains(graph, "example.org/library/internal/platform/"+path) != expected {
					t.Fatalf("YAML and Linux/%s imports disagree with %s for %s", arch, name, target.ID)
				}
			}
			if slices.Contains(graph, "github.com/pressly/goose/v3") {
				t.Fatalf("serving process %s links Goose", target.ID)
			}
		}
	}
	if len(expected) != 0 {
		t.Fatal("missing service in inventory")
	}
	if !c.Postgres {
		if _, err := os.Lstat(filepath.Join(l.product, "services/notes/migrations")); !os.IsNotExist(err) {
			t.Fatal("unexpected service SQL")
		}
	}
	run(t, l.product, "go", "build", "-mod=readonly", "./...")
	args := []string{"go", "test", "-count=1", "-mod=readonly", "./internal/platform/...", "./services/..."}
	if c.Postgres {
		args = append(args, "./dev/migrate")
	}
	run(t, l.product, args...)
	if c != (composition{}) {
		run(t, l.product, "go", "vet", "-tags=data", "./services/notes/...")
		run(t, l.product, "golangci-lint", "run", "--timeout=6m", "--build-tags=data", "--output.text.path=stderr", "./services/notes/...")
	}
}

func (l *lab) solo(t *testing.T) {
	t.Helper()
	run(t, l.product, "just", "build", "solo")
	run(t, l.product, "just", "test", "solo")
	l.smokeProduct(t, "solo")
}

func (l *lab) checkLocalRefs(t *testing.T) {
	t.Helper()
	run(t, l.product, "just", "add-service", "mirror", "api")
	image, _ := l.smokeProduct(t, "mirror")
	var refs map[string]string
	check(t, json.Unmarshal(read(t, l.product+"/out/local/refs.json"), &refs))
	if refs["mirror/mirror"] != image || refs["solo/solo"] == "" || refs["solo/solo"] == image {
		t.Fatal("expected two distinct product images")
	}
	snapshot := filepath.Join(t.TempDir(), "snapshot")
	run(t, l.product, "go", "run", "./dev/repo", "contexts", snapshot, "linux/"+l.arch, "mirror/mirror")
	const record = "/images/mirror/mirror/image.json"
	write(t, snapshot+record, read(t, l.product+"/out/local"+record))
	swapped, err := json.Marshal(map[string]string{"mirror/mirror": refs["solo/solo"]})
	check(t, err)
	write(t, snapshot+"/refs.json", swapped)
	cmd := exec.CommandContext(t.Context(), "go", "test", "-count=1", "-tags=smoke", "-run", "^TestContainers$", "-v", "./dev/internal/probe")
	cmd.Dir = l.product
	cmd.Env = append(cmd.Environ(), "SMOKE_ACTION=smoke", "SMOKE_TARGET=mirror/mirror", "SMOKE_SNAPSHOT="+snapshot)
	out, err := cmd.CombinedOutput()
	if err == nil || !bytes.Contains(out, []byte("mirror/mirror local image reference mismatch")) || bytes.Contains(out, []byte("mirror/mirror/isolated")) {
		t.Fatalf("expected rejection before startup, healthy=%t drain=%t", bytes.Contains(out, []byte("mirror/mirror healthy passed")), bytes.Contains(out, []byte("mirror/mirror drain passed")))
	}
}

func TestProducts(t *testing.T) {
	t.Run("minimal", func(t *testing.T) {
		l := newLab(t)
		l.generate(t, composition{})
		l.solo(t)
		l.checkLocalRefs(t)
	})
	t.Run("cacheOnly", func(t *testing.T) {
		c := composition{Cache: true}
		l := newLab(t)
		l.generate(t, c)
		l.buildImage(t)
		l.secrets(t, c)
		write(t, l.scratch+"/notes_app/access", []byte("allow"))
		l.network = l.start(t, "65532:65532", "sleep", nil, valkeyImage, "3600")
		cache := l.startCache(t)
		app := l.serve(t)
		l.probe(t, "TestCacheOnly")
		var hits int
		for line := range strings.Lines(stop(t, app)) {
			var event struct {
				Outcome string `json:"outcome"`
			}
			if json.Unmarshal([]byte(line), &event) == nil && event.Outcome == "cache_hit" {
				hits++
			}
		}
		if hits != 1 {
			t.Fatalf("expected a single warm cache-only response, got %d", hits)
		}
		stop(t, cache)
	})
}
