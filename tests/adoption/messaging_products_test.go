//go:build messaging

package adoption_test

import (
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
)

type exportedProduct string

func (root exportedProduct) command(t *testing.T, failure string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), args[0], args[1:]...)
	cmd.Dir = string(root)
	output, err := cmd.CombinedOutput()
	if (err == nil) != (failure == "") || !strings.Contains(string(output), failure) {
		t.Fatalf("%v: %v, expected diagnostic %q\n%s", args, err, failure, output)
	}
	return strings.TrimSpace(string(output))
}

func (root exportedProduct) snapshot(t *testing.T) map[string]string {
	t.Helper()
	result := map[string]string{}
	err := fs.WalkDir(os.DirFS(string(root)), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("unexpected product entry %s", path)
		}
		data, err := os.ReadFile(filepath.Join(string(root), path))
		if err != nil {
			return err
		}
		result[path] = string(data)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func (root exportedProduct) verifyExport(t *testing.T, template exportedProduct, keys []string) {
	t.Helper()
	files := root.snapshot(t)
	var meta map[string]string
	if err := json.Unmarshal([]byte(files[".foundation.json"]), &meta); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"module": "example.org/acme", "source_commit": template.command(t, "", "git", "rev-parse", "HEAD"), "generator_version": "1"}
	for _, k := range keys {
		want[k] = "true"
	}
	if !maps.Equal(meta, want) {
		t.Fatalf("provenance %v, want %v", meta, want)
	}
	var index struct {
		Files map[string]struct {
			Hash string `json:"sha256"`
		} `json:"files"`
	}
	if err := json.Unmarshal([]byte(files[".foundation-files.json"]), &index); err != nil {
		t.Fatal(err)
	}
	delete(files, ".foundation-files.json")
	if len(index.Files) != len(files) {
		t.Fatal("distribution inventory length differs")
	}
	for name, data := range files {
		if index.Files[name].Hash != fmt.Sprintf("%x", sha256.Sum256([]byte(data))) {
			t.Fatalf("stale hash for %s", name)
		}
		if strings.HasPrefix(name, "services/") || strings.HasPrefix(name, "tests/") || strings.Contains(name, "/testdata/") {
			t.Fatalf("reference file %s", name)
		}
		for _, token := range []string{"example.com/backend", string(template), string(root), "services/orders/", "services/audit/", "orders_app", "orders_worker", "orders.drafted.v1", "fixtureActor", "fixtureBuyer", "notes_app"} {
			if strings.Contains(data, token) {
				t.Fatalf("%s contains reference input %q", name, token)
			}
		}
	}
	for path, key := range map[string]string{
		"dev/migrate/main.go": "postgres", "internal/platform/redis/client.go": "cache", "dev/migrate/river.go": "jobs",
		"dev/templates/river.sql": "jobs", "internal/platform/jobs/client.go": "jobs", "internal/platform/jobs/enqueue/client.go": "jobs",
		"internal/platform/idempotency/key.go": "idempotency", "internal/platform/idempotency/schema.sql": "idempotency",
		"internal/platform/jetstream/client.go": "jetstream", "deploy/nats/README.md": "jetstream",
		"internal/platform/outbox/relay/worker.go": "outbox", "internal/platform/outbox/repair/repair.go": "outbox",
		"internal/platform/inbox/schema.sql": "inbox", "internal/platform/inbox/reconcile/reconcile.go": "inbox",
		"internal/platform/inbox/redrive/redrive.go": "inbox",
	} {
		if (files[path] != "") != slices.Contains(keys, key) {
			t.Fatalf("%s does not match %s selection", path, key)
		}
	}
	for dependency, key := range map[string]string{"github.com/riverqueue/river ": "jobs", "github.com/nats-io/nats.go ": "jetstream"} {
		if strings.Contains(files["go.mod"], dependency) != slices.Contains(keys, key) {
			t.Fatalf("%s does not match %s selection", dependency, key)
		}
	}
}

func TestMessagingProducts(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOENV", "off")
	t.Setenv("GOFLAGS", "")
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	template := exportedProduct(root)
	for _, tc := range []struct {
		name, options, keys, command string
	}{
		{"jobs", "--jobs", "postgres jobs", "reminders worker --jobs"},
		{"outbox", "--outbox", "postgres jobs jetstream outbox", "records api --outbox"},
		{"inbox", "--inbox", "postgres jetstream inbox", "history worker --inbox"},
		{"followup", "--inbox --outbox", "postgres jobs jetstream inbox outbox", "history worker --inbox --outbox"},
		{"idempotency", "--idempotency", "postgres idempotency", "records api --idempotency"},
		{"mixed", "--outbox --inbox --jobs --idempotency --cache", "postgres jobs jetstream outbox inbox idempotency cache", "records api --outbox --idempotency --jobs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			product := exportedProduct(filepath.Join(t.TempDir(), "acme"))
			template.command(t, "", append([]string{"go", "run", "./dev/generator", "new-project", "example.org/acme", string(product)}, strings.Fields(tc.options)...)...)
			product.verifyExport(t, template, strings.Fields(tc.keys))
			product.command(t, "", append([]string{"just", "add-service"}, strings.Fields(tc.command)...)...)
			if tc.name == "followup" {
				product.command(t, "", "just", "add-service", "alerts", "worker", "--inbox", "--jobs", "--outbox")
				product.command(t, "", "just", "generate")
			}
			product.command(t, "", "just", "list-targets", "--json")
			product.command(t, "", "go", "mod", "tidy", "-diff")
			if tc.name == "mixed" {
				product.edit(t)
				t.Run("boundaries", product.boundaries)
				product.command(t, "", "go", "test", "-count=1", "-mod=readonly", "./...")
			} else {
				product.command(t, "", "go", "test", "-count=1", "-mod=readonly", "./internal/platform/...", "./dev/migrate", "./services/...")
			}
			product.command(t, "", "go", "build", "-mod=readonly", "./...")
			if tc.name == "jobs" {
				before := product.snapshot(t)
				product.command(t, "missing --", "just", "add-worker", "reminders", "relay", "--outbox")
				if !maps.Equal(before, product.snapshot(t)) {
					t.Fatal("missing component changed the product")
				}
			}
			if tc.name == "outbox" {
				product.addLocalJobs(t)
			}
		})
	}
}

func (root exportedProduct) addLocalJobs(t *testing.T) {
	t.Helper()
	const registry = "services/records/internal/jobregistry/registry.go"
	before := root.snapshot(t)
	for _, preview := range []string{"--preview", ""} {
		args := strings.Fields("just add-worker records second --outbox " + preview)
		root.command(t, "duplicate outbox worker", args...)
	}
	preview := root.command(t, "", "just", "add-worker", "records", "local", "--preview", "--jobs")
	if !strings.Contains(preview, registry) || !maps.Equal(before, root.snapshot(t)) {
		t.Fatal("rejected addition or preview changed product or omitted registry update")
	}
	root.command(t, "", "just", "add-worker", "records", "local", "--jobs")
	after := root.snapshot(t)
	for name, content := range before {
		if name != registry && after[name] != content {
			t.Fatalf("adding local execution changed %s", name)
		}
	}
	root.command(t, "", "just", "add-worker", "records", "local", "--jobs")
	for range 2 {
		root.command(t, "", "just", "generate")
	}
	if !maps.Equal(after, root.snapshot(t)) {
		t.Fatal("repeat changed installed workers")
	}
	commands := root.command(t, "", "go", "run", "./dev/repo", "list")
	if commands != "records/local\nrecords/records\nrecords/records-worker" {
		t.Fatalf("unexpected commands: %s", commands)
	}
	root.command(t, "", "go", "build", "-mod=readonly", "./services/records/...")
}

func (root exportedProduct) edit(t *testing.T) {
	t.Helper()
	write := func(name, value string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(string(root), name), []byte(value), 0644); err != nil {
			t.Fatal(err)
		}
	}
	root.command(t, "", "just", "add-service", "solo", "api")
	root.command(t, "", "just", "add-worker", "records", "ticker")
	prior := root.snapshot(t)
	preview := root.command(t, "", "just", "add-worker", "records", "receive", "--preview", "--inbox")
	if !strings.Contains(preview, "00003_inbox.sql") || !strings.Contains(preview, `"mode":"durable"`) || !maps.Equal(prior, root.snapshot(t)) {
		t.Fatal("worker preview changed the product or omitted its mode or migration")
	}
	root.command(t, "", "just", "add-worker", "records", "receive", "--inbox")
	files := root.snapshot(t)
	const worker = "services/records/cmd/receive/main.go"
	const yaml = "services/records/etc/receive.yaml"
	const sql = "services/records/migrations/00001_idempotency.sql"
	if files[sql] == "" || files["services/records/migrations/00002_river.sql"] == "" || files["services/records/migrations/00003_inbox.sql"] == "" {
		t.Fatal("missing appended migration")
	}
	write(worker, strings.Replace(files[worker], "invalid local worker configuration", "invalid receiver configuration", 1))
	write(yaml, strings.Replace(files[yaml], "MaxConns: 12", "MaxConns: 14", 1))
	write("justfile", files["justfile"]+"\nproduct-task:\n    echo product\n")
	before := root.snapshot(t)
	if files[worker] == before[worker] || files[yaml] == before[yaml] {
		t.Fatal("worker edits did not apply")
	}
	root.command(t, "", "just", "add-worker", "records", "receive", "--inbox")
	root.command(t, "", "just", "add-worker", "records", "ticker")
	root.command(t, "incompatible existing worker", "just", "add-worker", "records", "receive", "--jobs")
	for range 2 {
		root.command(t, "", "just", "generate")
	}
	if !maps.Equal(before, root.snapshot(t)) {
		t.Fatal("repeat, conflict or regeneration changed editable product files")
	}
	root.command(t, "", "just", "list-targets", "--json")
	for _, name := range []string{"internal/platform/jobs/client.go", "internal/platform/inbox/schema.sql", "dev/templates/river.sql"} {
		if err := os.Remove(filepath.Join(string(root), name)); err != nil {
			t.Fatal(err)
		}
		root.command(t, name, "just", "list-targets", "--json")
		write(name, files[name])
	}
	write(".foundation.json", files[".foundation.json"]+"\n")
	root.command(t, ".foundation.json", "just", "list-targets", "--json")
	root.command(t, ".foundation.json", "just", "generate")
	root.command(t, ".foundation.json", "just", "add-worker", "records", "untracked")
	write(".foundation.json", files[".foundation.json"])
	for _, dep := range []string{"github.com/nats-io/nats.go", "github.com/riverqueue/river/rivermigrate"} {
		file := "services/records/internal/svc/accidental.go"
		write(file, fmt.Sprintf("package svc\nimport _ %q\n", dep))
		root.command(t, "records/records", "just", "list-targets", "--json")
		if err := os.Remove(filepath.Join(string(root), file)); err != nil {
			t.Fatal(err)
		}
	}
	if !maps.Equal(before, root.snapshot(t)) {
		t.Fatal("negative controls changed unrelated files")
	}
}
