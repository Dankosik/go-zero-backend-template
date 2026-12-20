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
	"runtime"
	"slices"
	"strings"
	"testing"
)

func TestDoctorProfiles(t *testing.T) {
	dir := t.TempDir()
	recipes, err := os.ReadFile("../../justfile")
	if err != nil {
		t.Fatal(err)
	}
	write(t, dir, "justfile", string(recipes))
	if err := os.Mkdir(filepath.Join(dir, "dev"), 0755); err != nil {
		t.Fatal(err)
	}
	write(t, dir, "dev/tools.sh", `printf '%s' "$1" > dispatched`)
	for _, profile := range []string{"core", "image", "release"} {
		run(t, dir, "just", "doctor", profile)
		if got := snapshot(t, dir)["dispatched"]; got != profile {
			t.Fatalf("doctor %s dispatched %q", profile, got)
		}
	}
	run(t, dir, "just", "doctor")
	before := snapshot(t, dir)
	if got := before["dispatched"]; got != "core" {
		t.Fatalf("doctor dispatched %q by default", got)
	}
	for _, profile := range []string{"install", "audit", "plugins", "unknown", "notcore", "image-extra", ""} {
		cmd := exec.CommandContext(t.Context(), "just", "doctor", profile)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err == nil || !maps.Equal(before, snapshot(t, dir)) {
			t.Errorf("doctor %q must fail before dispatch: %v\n%s", profile, err, out)
		}
	}
}

func TestGeneratorToolRequirements(t *testing.T) {
	t.Setenv("GOWORK", "off")
	for _, name := range []string{"GOCACHE", "GOMODCACHE"} {
		t.Setenv(name, strings.TrimSpace(run(t, "../..", "go", "env", name)))
	}
	t.Setenv("HOME", t.TempDir())
	t.Setenv("MISE_CEILING_PATHS", os.TempDir())
	full := os.Getenv("PATH")
	only := func(t *testing.T, tools ...string) {
		t.Helper()
		t.Setenv("PATH", full)
		bin := t.TempDir()
		for _, tool := range tools {
			path, err := exec.LookPath(tool)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(path, filepath.Join(bin, tool)); err != nil {
				t.Fatal(err)
			}
		}
		t.Setenv("PATH", bin)
	}
	host := []string{"go", "gofmt", "git", "just", "bash", "sh", "cp", "find", "awk", "cksum", "mkdir", "mktemp", "mv", "rm"}
	export := func(t *testing.T) string {
		t.Helper()
		product := filepath.Join(t.TempDir(), "product")
		only(t, "go", "git")
		run(t, "../..", "go", "run", "./dev/generator", "new-project", "example.org/acme", product)
		only(t, host...)
		return product
	}

	t.Run("worker", func(t *testing.T) {
		product := export(t)
		generator := filepath.Join(t.TempDir(), "generator")
		only(t, "go")
		run(t, product, "go", "build", "-o", generator, "./dev/generator")
		only(t)
		rejectGeneration(t, product, generator, "require go:", "add-service", "pulse", "worker")
		only(t, "go")
		run(t, product, generator, "add-service", "pulse", "worker")
		run(t, product, generator, "generate")
		run(t, product, generator, "check")
		only(t, host...)
		run(t, product, "just", "check")
	})

	t.Run("events", func(t *testing.T) {
		product := export(t)
		run(t, product, "just", "add-service", "pulse", "worker")
		const source = "api/events/pulse/events/v1/tick.proto"
		if err := os.MkdirAll(filepath.Dir(filepath.Join(product, source)), 0755); err != nil {
			t.Fatal(err)
		}
		write(t, product, source, `syntax = "proto3"; package pulse.events.v1; message Tick {}`)
		rejectGeneration(t, product, "just", "require buf:", "generate")
		only(t, append(host, "buf")...)
		rejectGeneration(t, product, "just", "require protoc-gen-go:", "check")
		only(t, append(host, "buf", "protoc-gen-go")...)
		run(t, product, "just", "generate")
		run(t, product, "just", "static-inputs")
	})

	t.Run("http", func(t *testing.T) {
		product, reference := export(t), export(t)
		rejectGeneration(t, product, "just", "require goctl:", "add-service", "solo", "api")
		run(t, product, "just", "tools", "--api")
		run(t, product, "just", "add-service", "solo", "api")
		bin := filepath.Join(product, ".tools/bin")
		installed, err := os.ReadDir(bin)
		if err != nil || len(installed) != 1 || installed[0].Name() != "goctl" {
			t.Fatalf("expected only goctl, got %v: %v", installed, err)
		}
		saved := filepath.Join(t.TempDir(), "goctl")
		if err := os.Rename(filepath.Join(bin, "goctl"), saved); err != nil {
			t.Fatal(err)
		}
		rejectGeneration(t, product, "just", "require goctl:", "check")
		t.Setenv("PATH", full)
		run(t, reference, "just", "verify-tools")
		run(t, reference, "just", "add-service", "solo", "api")
		if !maps.Equal(snapshot(t, product), snapshot(t, reference)) {
			t.Fatal("HTTP output differs with the full generator set")
		}
		only(t, host...)
		t.Setenv("PATH", filepath.Dir(saved)+string(os.PathListSeparator)+os.Getenv("PATH"))
		rejectGeneration(t, product, "just", "require buf:", "verify-tools")
		if err := os.Remove(filepath.Join(product, "services/solo/internal/handler/routes.go")); err != nil {
			t.Fatal(err)
		}
		rejectGeneration(t, product, "just", "generation would change", "check")
		run(t, product, "just", "generate")
		if err := os.Rename(saved, filepath.Join(bin, "goctl")); err != nil {
			t.Fatal(err)
		}
		run(t, product, "just", "check")
	})

	t.Run("rpc", func(t *testing.T) {
		product := export(t)
		rpc := []string{"goctl", "buf", "protoc", "protoc-gen-go", "protoc-gen-go-grpc"}
		for i, tool := range rpc {
			only(t, slices.Concat(host, rpc[:i], rpc[i+1:])...)
			rejectGeneration(t, product, "just", "require "+tool+":", "verify-tools")
			rejectGeneration(t, product, "just", "require "+tool+":", "add-service", "maths", "rpc")
		}
		only(t, append(host, rpc...)...)
		run(t, product, "just", "add-service", "maths", "rpc")
		only(t, append(host, "goctl")...)
		rejectGeneration(t, product, "just", "require buf:", "add-service", "calc", "api", "--rpc-client=maths")
		only(t, append(host, "buf")...)
		rejectGeneration(t, product, "just", "require goctl:", "add-service", "calc", "api", "--rpc-client=maths")
		only(t, append(host, "goctl", "buf")...)
		run(t, product, "just", "add-service", "calc", "api", "--rpc-client=maths")
		for i, tool := range rpc {
			only(t, slices.Concat(host, rpc[:i], rpc[i+1:])...)
			rejectGeneration(t, product, "just", "require "+tool+":", "generate")
			rejectGeneration(t, product, "just", "require "+tool+":", "check")
		}
		only(t, append(host, rpc...)...)
		run(t, product, "just", "generate")
		run(t, product, "just", "static-inputs")
		if err := os.Remove(filepath.Join(product, "api/http/calc.api")); err != nil {
			t.Fatal(err)
		}
		only(t, append(host, "goctl", "buf")...)
		rejectGeneration(t, product, "just", "require protoc:", "generate")
		rejectGeneration(t, product, "just", "require protoc:", "check")
	})
}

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
	initial := snapshot(t, product)
	checkInventory(t, initial)
	if initial["LICENSE"] != run(t, template, "git", "show", head+":LICENSE") {
		t.Fatal("export changed the committed license")
	}
	run(t, product, "go", "mod", "tidy", "-diff")
	run(t, product, "go", "build", "-mod=readonly", "./...")
	run(t, product, "go", "test", "-mod=readonly", "-count=1", "./...")
	tools := t.TempDir()
	generator := filepath.Join(tools, "generator")
	repo := filepath.Join(tools, "repo")
	run(t, product, "go", "build", "-mod=readonly", "-o", generator, "./dev/generator")
	run(t, product, "go", "build", "-mod=readonly", "-o", repo, "./dev/repo")
	rejectInventory(t, product, repo, "no services found")
	if !maps.Equal(initial, snapshot(t, product)) {
		t.Fatal("checking a product before its first service changed the export")
	}
	t.Run("generatorTools", func(t *testing.T) { checkGeneratorTools(t, product, generator, initial) })
	nested := filepath.Join(t.TempDir(), "nested")
	export := exec.CommandContext(t.Context(), generator, "new-project", "example.org/nested", nested)
	export.Dir = product
	if out, err := export.CombinedOutput(); err == nil || !strings.Contains(string(out), "add-service") || strings.Contains(string(out), "new-project") {
		t.Fatalf("product must offer only service generation: %v\n%s", err, out)
	}
	if _, err := os.Lstat(nested); !os.IsNotExist(err) {
		t.Fatalf("unexpected nested product: %v", err)
	}
	generate := func(args ...string) {
		t.Helper()
		run(t, product, append([]string{generator}, args...)...)
	}
	generate("add-service", "b2b", "rpc")
	if got := run(t, product, repo, "list"); got != "b2b/b2b\n" {
		t.Fatalf("unexpected first target: %q", got)
	}
	primary := filepath.Join(product, "services/b2b/cmd/b2b")
	removed := filepath.Join(filepath.Dir(product), "removed")
	if err := os.Rename(primary, removed); err != nil {
		t.Fatal(err)
	}
	rejectInventory(t, product, repo, "services/b2b/cmd/b2b: missing primary command")
	if err := os.Rename(removed, primary); err != nil {
		t.Fatal(err)
	}
	const schema = "api/proto/b2b/v1/b2b.proto"
	write(t, product, schema, snapshot(t, product)[schema]+"\n")
	generate("add-service", "calc", "api", "--rpc-client=b2b")
	checkGenerationGuards(t, product, generator)
	generate("add-service", "solo", "api")
	generate("add-service", "pulse", "worker")
	files := snapshot(t, product)
	generate("generate")
	if !maps.Equal(files, snapshot(t, product)) {
		t.Fatal("first regeneration changed the product created by add-service")
	}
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
	const operation = "services/solo/internal/handler/operation_test.go"
	const contract = "api/http/solo.api"
	const smoke = "services/solo/smoke/solo/smoke_test.go"
	write(t, product, logic, strings.Replace(files[logic], "* 2", "* 3", 1))
	wrong := exec.CommandContext(t.Context(), "go", "test", "-mod=readonly", "-count=1", "./services/solo/internal/handler")
	wrong.Dir = product
	if out, err := wrong.CombinedOutput(); err == nil || !strings.Contains(string(out), `got 200 {"result":15}, want 200 {"result":10}`) {
		t.Fatalf("the HTTP test must reject the wrong answer: %v\n%s", err, out)
	}
	edited := strings.Replace(files[logic], "req.Value == nil", "req.Value == nil || *req.Value < 0", 1)
	assertion := strings.NewReplacer(`{"value":5}`, `{"value":7}`, `{"result":10}`, `{"result":14}`).Replace(files[operation])
	if edited == files[logic] || assertion == files[operation] {
		t.Fatal("business edit did not apply")
	}
	write(t, product, logic, edited)
	write(t, product, operation, assertion)
	write(t, product, smoke, files[smoke]+"\n")
	const policy = "dev/policy/exceptions.json"
	const decision = `[{"owner":"acme","id":"EXAMPLE-2"}]`
	write(t, product, policy, decision)
	before := snapshot(t, product)
	generate("generate")
	if !maps.Equal(before, snapshot(t, product)) {
		t.Fatal("regeneration changed the product after an edit to logic or smoke tests")
	}
	cmd := exec.CommandContext(t.Context(), newProject[0], newProject[1:]...)
	cmd.Dir = template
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
	rejectGeneration(t, product, generator, fmt.Sprintf("modified file %q", routes), "generate")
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
	if after[policy] != decision {
		t.Fatal("regeneration changed the product's exception policy")
	}
	if after[logic] != edited || after[operation] != assertion || after[smoke] != files[smoke]+"\n" || after[repeat] == "" {
		t.Fatal("extending the API must preserve custom logic and probes and add the new logic")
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
	if regenerated := snapshot(t, product); regenerated[logic] != edited || regenerated[operation] != assertion {
		t.Fatal("regeneration lost the edited HTTP operation or its test")
	}
	tests := run(t, product, "go", "test", "-mod=readonly", "-count=1", "-v", "-run", "^TestHTTPOperation$",
		"./services/solo/internal/handler", "./services/calc/internal/handler")
	if strings.Count(tests, "--- PASS: TestHTTPOperation ") != 2 {
		t.Fatalf("expected the local and peer-backed HTTP cases to pass:\n%s", tests)
	}
	bin := t.TempDir()
	run(t, product, "go", "mod", "tidy", "-diff")
	run(t, product, "go", "build", "-o", bin, "./...")
	exercise(t, bin)
	checkEvents(t, product, generator, generate)

	owners := []string{"solo", "calc"}
	for _, owner := range owners {
		generate("add-worker", owner, "worker")
	}
	run(t, product, repo, "build")
	for _, owner := range owners {
		info, err := buildinfo.ReadFile(filepath.Join(product, "out/bin", owner, "worker/app"))
		if err != nil || info.Path != "example.org/acme/services/"+owner+"/cmd/worker" {
			t.Fatalf("incorrect secondary command for %s: %v, %v", owner, info, err)
		}
	}
}

func checkEvents(t *testing.T, product, generator string, generate func(...string)) {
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
	rejectGeneration(t, product, generator, binding, "generate")
	write(t, product, source, string(schema))
}

func rejectInventory(t *testing.T, product, repo, diagnostic string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), repo, "list", "--json")
	cmd.Dir = product
	if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), diagnostic) {
		t.Fatalf("expected inventory failure %q, got %v\n%s", diagnostic, err, out)
	}
}

func checkGenerationGuards(t *testing.T, product, generator string) {
	t.Helper()
	if err := os.Mkdir(filepath.Join(product, "services/notes"), 0755); err != nil {
		t.Fatal(err)
	}
	write(t, product, "services/notes/README.md", "Documentation")
	write(t, product, "services/calc/internal/handler/custom.go", "package handler\n")
	write(t, product, "internal/gen/b2bv1/README.md", "Wire contract")
	files := snapshot(t, product)
	remove := func(path string) {
		t.Helper()
		if err := os.Remove(filepath.Join(product, path)); err != nil {
			t.Fatal(err)
		}
	}
	rejectGeneration(t, product, generator, `missing RPC peer "lost"`, "add-service", "other", "api", "--rpc-client=lost")
	const extra = "internal/gen/b2bv1/unexpected.pb.go"
	write(t, product, extra, "package b2bv1\n")
	for _, command := range []string{"check", "generate"} {
		rejectGeneration(t, product, generator, "unexpected generated output "+extra, command)
	}
	remove(extra)

	const profile = "services/calc/service.profile"
	remove(profile)
	rejectGeneration(t, product, generator, profile+": missing profile", "check")
	remove("internal/gen/b2bv1/b2b.pb.go")
	rejectGeneration(t, product, generator, profile+": missing profile", "generate")
	write(t, product, profile, files[profile])

	run(t, product, generator, "generate")
	if !maps.Equal(files, snapshot(t, product)) {
		t.Fatal("expected only the missing RPC binding to be restored")
	}
}

func rejectGeneration(t *testing.T, product, generator, diagnostic string, args ...string) {
	t.Helper()
	before := snapshot(t, product)
	cmd := exec.CommandContext(t.Context(), generator, args...)
	cmd.Dir = product
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), diagnostic) {
		t.Errorf("%s: expected failure mentioning %q, got %v\n%s", cmd, diagnostic, err, out)
	}
	if !maps.Equal(before, snapshot(t, product)) {
		t.Fatalf("%s changed product files on failure", cmd)
	}
}

func checkGeneratorTools(t *testing.T, product, generator string, files map[string]string) {
	t.Helper()
	run(t, product, generator, "verify-tools")
	reject := func(t *testing.T, reason string, names ...string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), generator, append([]string{"verify-tools"}, names...)...)
		cmd.Dir = product
		if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), reason) {
			t.Fatalf("verify-tools: expected failure mentioning %q, got %v\n%s", reason, err, out)
		}
	}
	for _, tc := range []struct {
		name, reason string
		edits        []string
	}{
		{"wrongVersion", "goctl: unverified module golang.org/x/net", []string{"-require=golang.org/x/net@v0.0.0"}},
		{"replacement", "expected 4 pinned tools without replacements", []string{"-replace=go.opentelemetry.io/otel=../otel"}},
		{"wrongGoVersion", fmt.Sprintf(`dev/tools/go.mod: Go version "1.26.0" differs from go.mod %q`, strings.TrimPrefix(runtime.Version(), "go")), []string{"-go=1.26.0"}},
		{"wrongTool", "missing tool golang.org/x/vuln/cmd/govulncheck", []string{"-droptool=golang.org/x/vuln/cmd/govulncheck", "-tool=fixture.invalid/other"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const mod = "dev/tools/go.mod"
			t.Cleanup(func() { write(t, product, mod, files[mod]) })
			run(t, product, append([]string{"go", "-C", "dev/tools", "mod", "edit"}, tc.edits...)...)
			reject(t, tc.reason)
		})
	}
	t.Run("missingChecksum", func(t *testing.T) {
		const sum = "dev/tools/go.sum"
		t.Cleanup(func() { write(t, product, sum, files[sum]) })
		write(t, product, sum, strings.ReplaceAll(files[sum], "go.opentelemetry.io/otel/sdk ", "fixture.invalid/other "))
		reject(t, "goctl: unverified module go.opentelemetry.io/otel/sdk")
	})
	t.Run("swappedPlugin", func(t *testing.T) {
		grpc, err := exec.LookPath("protoc-gen-go-grpc")
		if err != nil {
			t.Fatal(err)
		}
		bin := t.TempDir()
		if err := os.Symlink(grpc, filepath.Join(bin, "protoc-gen-go")); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
		reject(t, `protoc-gen-go: package or Go version differs from dev/tools/go.mod, expected package "google.golang.org/protobuf/cmd/protoc-gen-go", got "google.golang.org/grpc/cmd/protoc-gen-go-grpc"`)
		if err := os.Symlink(grpc, filepath.Join(bin, "protoc-gen-go-grpc")); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", bin)
		run(t, product, generator, "verify-tools", "protoc-gen-go-grpc")
		reject(t, "protoc-gen-go: package or Go version differs", "protoc-gen-go", "protoc-gen-go-grpc")
	})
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
		owner := "shared"
		switch path {
		case ".foundation.json":
			owner = "provenance"
		case "go.mod", "go.sum", "README.md", "SECURITY.md", "dev/policy/mode", "dev/policy/exceptions.json",
			".github/renovate.json", ".github/workflows/ci.yml", ".github/workflows/candidate.yml":
			owner = "product"
		}
		if entry.Mode != "100644" || entry.Owner != owner || entry.SHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte(content))) {
			t.Errorf("incorrect distribution entry for %s (expected owner %s): %+v", path, owner, entry)
		}
	}
	for _, name := range []string{
		"LICENSE", "README.md", "SECURITY.md", ".github/workflows/ci.yml", ".github/workflows/candidate.yml",
		"build/Dockerfile", "build/docker-bake.hcl", "dev/verify.py", "dev/pr_gate.py", "mise.lock", "dev/repo/cli_test.go",
		"dev/tools/go.mod", "dev/tools/go.sum", "dev/generator/tools.go",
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
		"dev/product.sh", "dev/template_checks.py", "dev/main_guard.py", "dev/policy/service-tests.json", "dev/policy/contract-tests.txt",
		".github/workflows/main-guard.yml", ".github/workflows/main-deep.yml",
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
	if files["dev/policy/exceptions.json"] != "[]\n" {
		t.Error("new products must start with an empty exception policy")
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
