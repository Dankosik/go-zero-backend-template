//go:build foundation

package adoption_test

import (
	"encoding/json/v2"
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
	run(t, product, "go", "mod", "tidy", "-diff")
	generate := func(args ...string) {
		t.Helper()
		run(t, product, append([]string{"go", "run", "./dev/generator"}, args...)...)
	}
	generate("add-service", "maths", "rpc")
	const schema = "api/proto/maths/v1/maths.proto"
	write(t, product, schema, snapshot(t, product)[schema]+"\n")
	generate("add-service", "calc", "api", "--rpc-client=maths")
	generate("add-service", "solo", "api")
	generate("add-service", "pulse", "worker")
	generate("generate")
	files := snapshot(t, product)
	checkProduct(t, product, template, head, files)
	for _, name := range []string{"services/solo/internal/handler/routes.go", "services/solo/internal/types/types.go", "internal/gen/mathsv1/maths.pb.go", "internal/gen/mathsv1/maths_grpc.pb.go", "services/maths/internal/server/mathsserviceserver.go"} {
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
	edited := strings.Replace(files[logic], "req.Value == nil", "req.Value == nil || *req.Value < 0", 1)
	if edited == files[logic] {
		t.Fatal("business edit did not apply")
	}
	write(t, product, logic, edited)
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
	extra := strings.Replace(files[schema], "service MathsService {", "service MathsService {\n  rpc Repeat(RepeatRequest) returns (RepeatResponse);", 1)
	write(t, product, schema, extra+"\nmessage RepeatRequest {}\nmessage RepeatResponse {}\n")
	generate("generate")
	generate("check")
	after := snapshot(t, product)
	if after["services/maths/internal/logic/repeatlogic.go"] == "" || after["services/maths/internal/logic/doublelogic.go"] != files["services/maths/internal/logic/doublelogic.go"] {
		t.Fatal("RPC method evolution changed editable logic or omitted the new method")
	}
	if after[logic] != edited || after["services/solo/internal/logic/repeatlogic.go"] == "" ||
		!strings.Contains(after["services/solo/internal/handler/routes.go"], "/v1/repeat") {
		t.Fatal("extending the API must preserve custom logic and add the new route and logic")
	}
	bin := t.TempDir()
	run(t, product, "go", "mod", "tidy", "-diff")
	run(t, product, "go", "build", "-o", bin, "./...")
	run(t, product, "go", "test", "-count=1", "./...")
	exercise(t, bin)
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
		"services/*/cmd/*":           {"services/calc/cmd/calc", "services/maths/cmd/maths", "services/pulse/cmd/pulse", "services/solo/cmd/solo"},
		"services/*/internal/server": {"services/maths/internal/server"},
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
