//go:build foundation

package adoption_test

import (
	"crypto/sha256"
	"debug/buildinfo"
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

func TestAdopt(t *testing.T) {
	t.Setenv("GOWORK", "off")
	template, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	product := filepath.Join(t.TempDir(), "acme")
	head := strings.TrimSpace(run(t, template, "git", "rev-parse", "HEAD"))
	newProject := []string{"go", "run", "./dev/generator", "new-project", "example.org/acme", product}
	run(t, template, newProject...)
	checkInventory(t, snapshot(t, product))
	nested := filepath.Join(t.TempDir(), "nested")
	export := exec.CommandContext(t.Context(), "go", "run", "./dev/generator", "new-project", "example.org/nested", nested)
	export.Dir = product
	if out, err := export.CombinedOutput(); err == nil || !strings.Contains(string(out), "add-service") || strings.Contains(string(out), "new-project") {
		t.Fatalf("product must offer only service generation: %v\n%s", err, out)
	}
	if _, err := os.Lstat(nested); !os.IsNotExist(err) {
		t.Fatalf("unexpected nested product: %v", err)
	}
	run(t, product, "go", "mod", "tidy", "-diff")
	generate := func(args ...string) {
		t.Helper()
		run(t, product, append([]string{"go", "run", "./dev/generator"}, args...)...)
	}
	generate("add-service", "b2b", "rpc")
	const schema = "api/proto/b2b/v1/b2b.proto"
	write(t, product, schema, snapshot(t, product)[schema]+"\n")
	generate("add-service", "calc", "api", "--rpc-client=b2b")
	generate("add-service", "solo", "api")
	generate("add-service", "pulse", "worker")
	generate("generate")
	files := snapshot(t, product)
	checkProduct(t, product, template, head, files)
	for _, name := range []string{"services/solo/internal/handler/routes.go", "services/solo/internal/types/types.go", "internal/gen/b2bv1/b2b.pb.go", "internal/gen/b2bv1/b2b_grpc.pb.go", "services/b2b/internal/server/b2bserviceserver.go"} {
		if err := os.Remove(filepath.Join(product, name)); err != nil {
			t.Fatal(err)
		}
	}
	generate("generate")
	generate("check")
	if !maps.Equal(files, snapshot(t, product)) {
		t.Fatal("regeneration changed the product")
	}

	const logic = "services/solo/internal/logic/doublelogic.go"
	const contract = "api/http/solo.api"
	const smoke = "services/solo/smoke/solo/smoke_test.go"
	edited := strings.Replace(files[logic], "req.Value == nil", "req.Value == nil || *req.Value < 0", 1)
	if edited == files[logic] {
		t.Fatal("business edit did not apply")
	}
	write(t, product, logic, edited)
	write(t, product, smoke, files[smoke]+"\n")
	cmd := exec.CommandContext(t.Context(), newProject[0], newProject[1:]...)
	cmd.Dir = template
	before := snapshot(t, product)
	if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "already exists") || !maps.Equal(before, snapshot(t, product)) {
		t.Fatalf("new-project must reject an existing product without changes: %v\n%s", err, out)
	}
	spec, ok := strings.CutSuffix(strings.TrimSpace(files[contract]), "}")
	if !ok {
		t.Fatalf("missing service block in %s", contract)
	}
	write(t, product, contract, spec+`    @handler Repeat
    post /v1/repeat (DoubleRequest) returns (DoubleResponse)
}
`)
	const routes = "services/solo/internal/handler/routes.go"
	write(t, product, routes, files[routes]+"\n")
	before = snapshot(t, product)
	conflict := exec.CommandContext(t.Context(), "go", "run", "./dev/generator", "generate")
	conflict.Dir = product
	if out, err := conflict.CombinedOutput(); err == nil || !strings.Contains(string(out), "modified file") || !maps.Equal(before, snapshot(t, product)) {
		t.Fatalf("regeneration must preserve the entire tree on conflict: %v\n%s", err, out)
	}
	write(t, product, routes, files[routes])
	extra := strings.Replace(files[schema], "service B2BService {", "service B2BService {\n  rpc Repeat(RepeatRequest) returns (RepeatResponse);", 1)
	write(t, product, schema, extra+"\nmessage RepeatRequest {}\nmessage RepeatResponse {}\n")
	generate("generate")
	generate("check")
	after := snapshot(t, product)
	if after["services/b2b/internal/logic/repeatlogic.go"] == "" || after["services/b2b/internal/logic/doublelogic.go"] != files["services/b2b/internal/logic/doublelogic.go"] {
		t.Fatal("RPC method evolution changed editable logic or omitted the new method")
	}
	const repeat = "services/solo/internal/logic/repeatlogic.go"
	if after[logic] != edited || after[smoke] != files[smoke]+"\n" || after[repeat] == "" ||
		!strings.Contains(after["services/solo/internal/handler/routes.go"], "/v1/repeat") {
		t.Fatal("extending the API must preserve custom logic and probes and add the new route and logic")
	}
	implementation := strings.Replace(after[repeat], `return nil, errors.New("operation not implemented")`,
		`if req.Value == nil {
		return nil, errors.New("missing value")
	}
	return &types.DoubleResponse{Result: int64(*req.Value)}, nil`, 1)
	if implementation == after[repeat] {
		t.Fatal("new method edit did not apply")
	}
	write(t, product, repeat, implementation)
	generate("generate")
	generate("check")
	bin := t.TempDir()
	run(t, product, "go", "mod", "tidy", "-diff")
	run(t, product, "go", "build", "-o", bin, "./...")
	run(t, product, "go", "test", "-count=1", "./...")
	exercise(t, bin)
	checkEvents(t, product, generate)
	checkSecondaryCommands(t, product, files)
}

func checkEvents(t *testing.T, product string, generate func(...string)) {
	t.Helper()
	const source = "api/events/orders/events/v1/order_drafted.proto"
	const binding = "internal/gen/events/orders/v1/order_drafted.pb.go"
	before := snapshot(t, product)
	if before[source] != "" || before[binding] != "" {
		t.Fatal("shop events leaked into the product")
	}
	generate("add-service", "orders", "api")
	schema, err := os.ReadFile(filepath.Join("testdata/messaging", source))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(filepath.Join(product, source)), 0755); err != nil {
		t.Fatal(err)
	}
	write(t, product, source, string(schema))
	generate("generate")
	first := snapshot(t, product)
	for name, content := range before {
		if first[name] != content {
			t.Fatalf("adding events changed %s", name)
		}
	}
	fixture, err := os.ReadFile(filepath.Join("testdata/messaging", binding))
	if err != nil {
		t.Fatal(err)
	}
	if first[binding] != string(fixture) {
		t.Fatal("product generation differs from the committed OrderDrafted fixture")
	}
	if err := os.Remove(filepath.Join(product, binding)); err != nil {
		t.Fatal(err)
	}
	generate("generate")
	if !maps.Equal(first, snapshot(t, product)) {
		t.Fatal("regeneration changed the event product")
	}
	generate("check")
	if err := os.Remove(filepath.Join(product, source)); err != nil {
		t.Fatal(err)
	}
	removed := snapshot(t, product)
	cmd := exec.CommandContext(t.Context(), "go", "run", "./dev/generator", "generate")
	cmd.Dir = product
	if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), binding) || !maps.Equal(removed, snapshot(t, product)) {
		t.Fatalf("missing source must preserve bindings and profiles: %v\n%s", err, out)
	}
	write(t, product, source, string(schema))
}

func checkSecondaryCommands(t *testing.T, product string, files map[string]string) {
	t.Helper()
	owners := []string{"solo", "calc"}
	for _, owner := range owners {
		root := "services/" + owner
		for _, name := range []string{"cmd/worker", "smoke/worker"} {
			if err := os.MkdirAll(filepath.Join(product, root, name), 0755); err != nil {
				t.Fatal(err)
			}
		}
		command := strings.Replace(files["services/pulse/cmd/pulse/main.go"], "services/pulse/etc/pulse.yaml", root+"/etc/worker.yaml", 1)
		write(t, product, root+"/cmd/worker/main.go", command)
		write(t, product, root+"/etc/worker.yaml", files["services/pulse/etc/pulse.yaml"])
		write(t, product, root+"/smoke/worker/case.json", `{"kind":"worker"}`)
		write(t, product, root+"/smoke/worker/smoke_test.go", files["services/pulse/smoke/pulse/smoke_test.go"])
	}
	run(t, product, "go", "run", "./dev/repo", "build")
	for _, owner := range owners {
		info, err := buildinfo.ReadFile(filepath.Join(product, "out/bin", owner, "worker/app"))
		if err != nil || info.Path != "example.org/acme/services/"+owner+"/cmd/worker" {
			t.Fatalf("incorrect secondary command for %s: %v, %v", owner, info, err)
		}
	}
}

func checkInventory(t *testing.T, files map[string]string) {
	t.Helper()
	var index struct {
		Version int    `json:"version"`
		Profile string `json:"profile"`
		Files   map[string]struct {
			Mode   string `json:"mode"`
			Owner  string `json:"owner"`
			SHA256 string `json:"sha256"`
		} `json:"files"`
	}
	const inventory = ".foundation-files.json"
	if err := json.Unmarshal([]byte(files[inventory]), &index); err != nil || index.Version != 1 || index.Profile != "product" || len(index.Files) != len(files)-1 {
		t.Fatalf("invalid distribution inventory: %v", err)
	}
	for path, content := range files {
		if path == inventory {
			continue
		}
		entry := index.Files[path]
		if entry.Mode != "100644" || entry.Owner == "" || entry.SHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte(content))) {
			t.Errorf("incorrect distribution entry for %s", path)
		}
	}
	for _, name := range []string{
		"LICENSE", "README.md", "SECURITY.md", ".github/workflows/ci.yml", ".github/workflows/candidate.yml",
		"build/Dockerfile", "build/docker-bake.hcl", "dev/verify.py", "mise.lock", "dev/repo/cli_test.go",
		"dev/generator/boundaries_test.go", "dev/generator/publish_test.go", "dev/internal/profile/profile.go",
		"dev/internal/probe/compose_test.go", "dev/internal/probe/plan_test.go", "dev/internal/probe/runtime_test.go",
		"dev/internal/probe/data_test.go", "internal/probe/stores.go", "internal/probe/request.go",
		"internal/platform/local/config_test.go", "internal/platform/peer/client_test.go", "internal/platform/peer/server_test.go",
		"internal/platform/web/json_test.go", "internal/platform/web/server_test.go",
	} {
		if files[name] == "" {
			t.Errorf("missing required product asset %s", name)
		}
	}
	for _, name := range []string{
		"dev/generator/project.go", "dev/generator/project_test.go",
		"dev/templates/product.md", "dev/templates/product-security.md", "dev/template.just",
		"dev/migrate/main.go", "dev/postgres.just", "dev/migrations.py", "deploy/postgres.sql", "internal/platform/postgres/pool.go",
		"internal/platform/redis/client.go", "deploy/valkey.conf",
	} {
		if _, ok := files[name]; ok {
			t.Errorf("unexpected template asset %s", name)
		}
	}
	if files["dev/policy/mode"] != "product\n" {
		t.Error("product policy missing")
	}
}

func run(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), args[0], args[1:]...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s: %v\n%s", cmd, err, out)
	}
	return string(out)
}

func write(t *testing.T, dir, path, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, path), []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}

func snapshot(t *testing.T, dir string) map[string]string {
	t.Helper()
	root := os.DirFS(dir)
	files := make(map[string]string)
	err := fs.WalkDir(root, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := fs.ReadFile(root, path)
		files[path] = string(data)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func checkProduct(t *testing.T, dir, template, head string, files map[string]string) {
	t.Helper()
	var manifest map[string]string
	if err := json.Unmarshal([]byte(files[".foundation.json"]), &manifest); err != nil ||
		manifest["source_commit"] != head || manifest["module"] != "example.org/acme" || manifest["generator_version"] == "" {
		t.Fatalf("expected product provenance from %s, got %v: %v", head, manifest, err)
	}
	if !strings.HasPrefix(files["go.mod"], "module example.org/acme\n") {
		t.Fatal("product module path was not applied")
	}
	for pattern, want := range map[string][]string{
		"services/*/cmd/*":                 {"services/b2b/cmd/b2b", "services/calc/cmd/calc", "services/pulse/cmd/pulse", "services/solo/cmd/solo"},
		"services/*/smoke/*/smoke_test.go": {"services/b2b/smoke/b2b/smoke_test.go", "services/calc/smoke/calc/smoke_test.go", "services/pulse/smoke/pulse/smoke_test.go", "services/solo/smoke/solo/smoke_test.go"},
		"services/*/internal/server":       {"services/b2b/internal/server"},
	} {
		got, err := fs.Glob(os.DirFS(dir), pattern)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("%s: want %v, got %v: %v", pattern, want, got, err)
		}
	}
	forbidden := []string{
		template, filepath.Dir(dir), "/Users/", "/home/", "example.com/backend",
		"services/quotes/", "services/rates/", "quotes-api", "rates.v1", "fee_cents",
	}
	for path, content := range files {
		for _, token := range forbidden {
			if strings.Contains(path, token) || strings.Contains(content, token) {
				t.Fatalf("product file %q contains %q", path, token)
			}
		}
	}
}
