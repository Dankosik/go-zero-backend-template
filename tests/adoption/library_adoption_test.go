//go:build integration

package adoption_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.yaml.in/yaml/v2"
	"golang.org/x/mod/modfile"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/probe"
)

const standaloneProductApp = "services/standalone"

type adoptedStandalone struct {
	name   string
	module string
	dir    string
	bin    string
	mod    *modfile.File
	tests  adoptiontest.GoTestResult
	deps   []string
	mods   []string
}

func TestStandaloneLibraryAdoptionModes(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)

	full := prepareAdoptedStandalone(t, root, "full", "example.org/acme-full", true)
	selected := prepareAdoptedStandalone(t, root, "selected", "example.org/acme-selected", false)

	assertStandaloneModules(t, full, selected)
	assertStandaloneExecutedTests(t, full, selected)
	assertStandaloneCommandDependencies(t, full, selected)

	for _, product := range []*adoptedStandalone{full, selected} {
		verifyStandaloneProcess(t, product)
	}
}

func prepareAdoptedStandalone(t *testing.T, root, name, module string, wholeLibrary bool) *adoptedStandalone {
	t.Helper()
	dir := t.TempDir()
	binDir := t.TempDir()

	for _, file := range []string{"LICENSE", "go.mod", "go.sum"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	if wholeLibrary {
		check(t, os.CopyFS(filepath.Join(dir, "internal", "platform"), os.DirFS(filepath.Join(root, "internal", "platform"))))
	} else {
		for _, pkg := range []string{"endpoint", "runtime", "web"} {
			check(t, os.CopyFS(filepath.Join(dir, "internal", "platform", pkg), os.DirFS(filepath.Join(root, "internal", "platform", pkg))))
		}
	}

	serviceDir := filepath.Join(dir, standaloneProductApp)
	check(t, os.CopyFS(serviceDir, os.DirFS(filepath.Join(root, "examples", "standalone"))))
	for _, generated := range []string{"internal/handler/routes.go", "internal/types/types.go"} {
		check(t, os.Remove(filepath.Join(serviceDir, generated)))
	}

	rewriteProductModule(t, dir, module, "example.com/backend/examples/standalone", module+"/"+standaloneProductApp)
	regenerateStandaloneBindings(t, dir, module)
	assertNoTemplateReferences(t, dir)

	run(t, dir, "go", "mod", "tidy")
	run(t, dir, "go", "mod", "verify")

	var mod *modfile.File
	if wholeLibrary {
		mod = adoptiontest.Product(t, dir)
	} else {
		mod = adoptiontest.Product(t, dir,
			"github.com/jackc/pgx/v5",
			"github.com/pressly/goose/v3",
			"github.com/riverqueue/",
			"github.com/nats-io/",
			"github.com/redis/go-redis/v9",
			"github.com/alicebob/miniredis/",
			"golang.org/x/oauth2",
		)
	}

	required := []adoptiontest.RequiredTest{
		{Package: module + "/internal/platform/endpoint", Test: "TestTarget"},
		{Package: module + "/internal/platform/runtime", Test: "TestServerConfig"},
		{Package: module + "/internal/platform/runtime/safelog", Test: "TestWriterFiltersUnknownFieldsAndRawErrors"},
		{Package: module + "/internal/platform/runtime/correlation", Test: "TestParseTraceparentMatchesOTelExtractor"},
		{Package: module + "/internal/platform/web", Test: "TestDecodeRejectsUnsupportedRepresentation"},
		{Package: module + "/internal/platform/web", Test: "TestLocalServer"},
		{Package: module + "/" + standaloneProductApp + "/internal/handler", Test: "TestHTTPOperation"},
	}
	if wholeLibrary {
		required = append(required,
			adoptiontest.RequiredTest{Package: module + "/internal/platform/delegation", Test: "TestNewServerAndExchangerValidation"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/idempotency", Test: "TestKey"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/identity/bearer", Test: "TestBearerRejectsInvalidCredentialsBeforeOperation"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/inbox/consume", Test: "TestRetryDelayFollowsDurable"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/jetstream", Test: "TestPublishRequiresStableIdentity"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/jobs", Test: "TestServeRejectsInvalidConfigAndNilHooks"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/mail/worker", Test: "TestWorkerValidation"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/outbox/record", Test: "TestPublicationMessage"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/postgres", Test: "TestCommitOutcome"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/providerhttp", Test: "TestParseHTTPSBaseURLAndNewClientValidation"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/recovery", Test: "TestLoadOneConfiguration"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/regfile", Test: "TestReadAcceptsRegularFilesAndSymlinks"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/redis/display", Test: "TestConfigValidationAndZeroValue"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/telemetry", Test: "TestConfigValidation"},
		)
	}

	testResult := adoptiontest.RunGoTestResult(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./..."}, required...)

	bin := filepath.Join(binDir, "standalone-"+name)
	run(t, dir, "go", "build", "-mod=readonly", "-o", bin, "./"+standaloneProductApp+"/cmd/standalone")
	deps := adoptiontest.Paths(strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", "./"+standaloneProductApp+"/cmd/standalone")))
	mods := adoptiontest.Binary(t, bin)

	return &adoptedStandalone{
		name:   name,
		module: module,
		dir:    dir,
		bin:    bin,
		mod:    mod,
		tests:  testResult,
		deps:   deps,
		mods:   mods,
	}
}

func assertStandaloneModules(t *testing.T, full, selected *adoptedStandalone) {
	t.Helper()
	if full.mod.Module.Mod.Path != full.module || selected.mod.Module.Mod.Path != selected.module {
		t.Fatalf("unexpected module paths full=%q selected=%q", full.mod.Module.Mod.Path, selected.mod.Module.Mod.Path)
	}
	fullRequires := make(map[string]bool, len(full.mod.Require))
	for _, req := range full.mod.Require {
		fullRequires[req.Mod.Path] = true
	}
	selectedRequires := make(map[string]bool, len(selected.mod.Require))
	for _, req := range selected.mod.Require {
		selectedRequires[req.Mod.Path] = true
	}
	for _, extra := range []string{
		"github.com/jackc/pgx/v5",
		"github.com/riverqueue/river",
		"github.com/nats-io/nats.go",
		"github.com/redis/go-redis/v9",
		"golang.org/x/oauth2",
	} {
		if !fullRequires[extra] {
			t.Fatalf("whole-library go.mod missing expected retained module %s", extra)
		}
		if selectedRequires[extra] {
			t.Fatalf("selected-packages go.mod unexpectedly retained module %s", extra)
		}
	}
}

func assertStandaloneExecutedTests(t *testing.T, full, selected *adoptedStandalone) {
	t.Helper()
	for _, product := range []*adoptedStandalone{full, selected} {
		wantPkgs := packagesWithTestsInModule(t, product.dir)
		if !slices.Equal(product.tests.Packages, wantPkgs) {
			t.Fatalf("%s executed packages = %v, want all test packages %v", product.name, product.tests.Packages, wantPkgs)
		}
	}

	shared := func(rel string) bool {
		return rel == "internal/platform/endpoint" ||
			rel == "internal/platform/runtime" ||
			strings.HasPrefix(rel, "internal/platform/runtime/") ||
			rel == "internal/platform/web" ||
			strings.HasPrefix(rel, standaloneProductApp+"/")
	}
	fullTests := make(map[adoptiontest.RequiredTest]bool)
	for _, test := range full.tests.Tests {
		test.Package = strings.TrimPrefix(test.Package, full.module+"/")
		if shared(test.Package) {
			fullTests[test] = true
		}
	}
	for _, test := range selected.tests.Tests {
		test.Package = strings.TrimPrefix(test.Package, selected.module+"/")
		if !shared(test.Package) {
			t.Fatalf("selected product executed unexpected package %s", test.Package)
		}
		if !fullTests[test] {
			t.Fatalf("full product missed test executed in selected product: %s.%s", test.Package, test.Test)
		}
		delete(fullTests, test)
	}
	for missing := range fullTests {
		t.Errorf("selected product missed test executed in full product: %s.%s", missing.Package, missing.Test)
	}
	if len(full.tests.Packages) <= len(selected.tests.Packages) {
		t.Fatalf("expected full product to execute extra platform packages beyond selected (%d vs %d)", len(full.tests.Packages), len(selected.tests.Packages))
	}
	t.Logf("full executed %d packages (%d tests/subtests); selected executed %d packages (%d tests/subtests)",
		len(full.tests.Packages), len(full.tests.Tests), len(selected.tests.Packages), len(selected.tests.Tests))
}

func assertStandaloneCommandDependencies(t *testing.T, full, selected *adoptedStandalone) {
	t.Helper()
	forbiddenModules := []string{
		"example.com/backend",
		"example.com/backend/",
		"github.com/jackc/pgx/v5",
		"github.com/pressly/goose/v3",
		"github.com/riverqueue/",
		"github.com/nats-io/",
		"github.com/redis/go-redis/v9",
		"github.com/alicebob/miniredis/",
		"golang.org/x/oauth2",
	}
	unusedPlatform := []string{
		"internal/platform/delegation",
		"internal/platform/event",
		"internal/platform/idempotency",
		"internal/platform/identity",
		"internal/platform/inbox",
		"internal/platform/jetstream",
		"internal/platform/jobs",
		"internal/platform/mail",
		"internal/platform/outbox",
		"internal/platform/peer",
		"internal/platform/postgres",
		"internal/platform/providerhttp",
		"internal/platform/recovery",
		"internal/platform/redis",
		"internal/platform/regfile",
		"internal/platform/telemetry",
	}

	for _, product := range []*adoptedStandalone{full, selected} {
		deps := adoptiontest.Paths(product.deps)
		mods := adoptiontest.Paths(product.mods)
		deps.Reject(t, forbiddenModules...)
		mods.Reject(t, forbiddenModules...)
		for _, unused := range unusedPlatform {
			p := product.module + "/" + unused
			deps.Reject(t, p, p+"/")
		}
	}

	fullDeps := normalizePaths(full.deps, full.module)
	selectedDeps := normalizePaths(selected.deps, selected.module)
	if !slices.Equal(fullDeps, selectedDeps) {
		t.Fatalf("standalone command go list -deps diverged between full and selected")
	}
	fullMods := normalizeBinaryModules(full.mods, full.module)
	selectedMods := normalizeBinaryModules(selected.mods, selected.module)
	if !slices.Equal(fullMods, selectedMods) {
		t.Fatalf("standalone binary modules diverged between full and selected")
	}
}

func verifyStandaloneProcess(t *testing.T, product *adoptedStandalone) {
	t.Helper()
	missingCmd := exec.CommandContext(t.Context(), product.bin)
	missingCmd.Dir = product.dir
	missingCmd.Env = strippedStandaloneEnv(t)
	if out, err := missingCmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "standalone failed to start or close") {
		t.Fatalf("%s without -f got err=%v out=%q, want startup failure", product.name, err, out)
	}

	addr := freeLoopbackAddr(t)
	cfgRel := filepath.Join(standaloneProductApp, "etc", "standalone.yaml")
	write(t, filepath.Join(product.dir, cfgRel), marshalLocalYAML(t, addr))

	logs := &probe.SyncBuffer{}
	cmdCtx, stop := context.WithCancel(t.Context())
	cmd := exec.CommandContext(cmdCtx, product.bin, "-f", cfgRel)
	cmd.Dir = product.dir
	cmd.Env = strippedStandaloneEnv(t)
	cmd.Stdout, cmd.Stderr = logs, logs
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 10 * time.Second
	check(t, cmd.Start())
	waitCmd := sync.OnceValue(func() error {
		stop()
		return cmd.Wait()
	})
	t.Cleanup(func() { _ = waitCmd() })

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if ready := probe.WaitReady(ctx, "http://"+addr, http.StatusOK, 65536); ready.Err != nil || ready.Status != http.StatusOK {
		t.Fatalf("standalone binary %s did not become ready: status=%d err=%v\n%s", product.bin, ready.Status, ready.Err, logs.String())
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/v1/double", strings.NewReader(`{"value":5}`))
	check(t, err)
	req.Header.Set("Content-Type", "application/json")
	res := probe.Send(req, 8192)
	var out struct {
		Result int64 `json:"result"`
	}
	if res.Err != nil || res.Status != http.StatusOK || json.Unmarshal(res.Body, &out) != nil || out.Result != 10 {
		t.Fatalf("POST /v1/double = status=%d body=%s err=%v, want 200 result=10", res.Status, res.Body, res.Err)
	}

	if err := waitCmd(); err != nil && (!errors.Is(err, context.Canceled) || cmd.ProcessState == nil || !cmd.ProcessState.Success()) {
		t.Fatalf("%s-standalone did not drain cleanly: %v\n%s", product.name, err, logs.String())
	}
}

func rewriteProductModule(t *testing.T, dir, module string, moves ...string) {
	t.Helper()
	run(t, dir, "go", "mod", "edit", "-module="+module)
	paths := strings.NewReplacer(append(moves, "example.com/backend", module)...)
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

func regenerateStandaloneBindings(t *testing.T, dir, module string) {
	t.Helper()
	stage, err := filepath.EvalSymlinks(t.TempDir())
	check(t, err)
	spec := read(t, filepath.Join(dir, standaloneProductApp, "standalone.api"))
	write(t, filepath.Join(stage, standaloneProductApp, "standalone.api"), spec)

	parsed, err := modfile.Parse("go.mod", read(t, filepath.Join(dir, "go.mod")), nil)
	check(t, err)
	stageMod := &modfile.File{}
	check(t, stageMod.AddModuleStmt(parsed.Module.Mod.Path))
	if parsed.Go != nil {
		check(t, stageMod.AddGoStmt(parsed.Go.Version))
	}
	formatted, err := stageMod.Format()
	check(t, err)
	write(t, filepath.Join(stage, "go.mod"), formatted)
	run(t, stage, "go", "work", "init", ".")
	run(t, stage, "env", "HOME="+stage, "TMPDIR="+stage, "GOWORK="+stage+"/go.work",
		"goctl", "api", "go", "--api", standaloneProductApp+"/standalone.api", "--dir", standaloneProductApp)

	routesPath := filepath.Join(dir, standaloneProductApp, "internal", "handler", "routes.go")
	typesPath := filepath.Join(dir, standaloneProductApp, "internal", "types", "types.go")
	routes := read(t, filepath.Join(stage, standaloneProductApp, "internal", "handler", "routes.go"))
	types := read(t, filepath.Join(stage, standaloneProductApp, "internal", "types", "types.go"))
	if !bytes.Contains(routes, []byte(module+"/"+standaloneProductApp+"/internal/svc")) {
		t.Fatalf("regenerated routes.go missing product import %s:\n%s", module, routes)
	}
	write(t, routesPath, routes)
	write(t, typesPath, types)
}

func assertNoTemplateReferences(t *testing.T, dir string) {
	t.Helper()
	check(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		name := entry.Name()
		if name != "go.mod" && !strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, ".api") &&
			!strings.HasSuffix(name, ".proto") && !strings.HasSuffix(name, ".yaml") && !strings.HasSuffix(name, ".yml") {
			return nil
		}
		raw := string(read(t, path))
		for _, bad := range []string{"example.com/backend", "tests/fixtures/", "dev/check_boundaries"} {
			if strings.Contains(raw, bad) {
				t.Fatalf("adopted product file %s retained template reference %q", path, bad)
			}
		}
		return nil
	}))
}

func packagesWithTestsInModule(t *testing.T, dir string) []string {
	t.Helper()
	pkgs := strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-f", "{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}}{{end}}", "./..."))
	slices.Sort(pkgs)
	return pkgs
}

func normalizePaths(paths []string, module string) []string {
	out := make([]string, len(paths))
	for i, p := range paths {
		out[i] = strings.ReplaceAll(p, module, "<product>")
	}
	slices.Sort(out)
	return out
}

func normalizeBinaryModules(mods []string, module string) []string {
	out := slices.DeleteFunc(slices.Clone(mods), func(m string) bool {
		return m == module
	})
	slices.Sort(out)
	return out
}

func marshalLocalYAML(t *testing.T, listenOn string) []byte {
	t.Helper()
	raw, err := yaml.Marshal(struct {
		Profile       string `yaml:"Profile"`
		ListenOn      string `yaml:"ListenOn"`
		TimeoutMillis int64  `yaml:"TimeoutMillis"`
		MaxConcurrent int    `yaml:"MaxConcurrent"`
		MaxBytes      int64  `yaml:"MaxBytes"`
	}{
		Profile:       "local",
		ListenOn:      listenOn,
		TimeoutMillis: 1000,
		MaxConcurrent: 32,
		MaxBytes:      4096,
	})
	check(t, err)
	return raw
}

func strippedStandaloneEnv(t *testing.T) []string {
	t.Helper()
	home := t.TempDir()
	return []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + home,
		"TMPDIR=" + home,
	}
}
