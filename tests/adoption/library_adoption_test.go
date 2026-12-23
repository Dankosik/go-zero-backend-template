//go:build integration

package adoption_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/mod/modfile"

	"example.com/backend/tests/fixtures/adoptiontest"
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
		verifyStandaloneProcess(t, product, 0, "")
	}

	verifySharedFixAndSelectivePort(t, full, selected)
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

	applyDoubleLowerBound(t, serviceDir, module, 0)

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
		{Package: module + "/internal/platform/runtime", Test: "TestSafeLogWriterFiltersUnknownFieldsAndRawErrors"},
		{Package: module + "/internal/platform/runtime/correlation", Test: "TestParseTraceparentMatchesOTelExtractor"},
		{Package: module + "/internal/platform/web", Test: "TestDecodeRejectsUnsupportedRepresentation"},
		{Package: module + "/internal/platform/web", Test: "TestLocalServer"},
		{Package: module + "/" + standaloneProductApp + "/internal/handler", Test: "TestHTTPOperation"},
		{Package: module + "/" + standaloneProductApp + "/internal/handler", Test: "TestDoubleLowerBound"},
	}
	if wholeLibrary {
		required = append(required,
			adoptiontest.RequiredTest{Package: module + "/internal/platform/delegation", Test: "TestNewServerAndExchangerValidation"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/idempotency", Test: "TestKey"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/identity/bearer", Test: "TestBearerResourceAndIssuerIsolation"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/inbox/consume", Test: "TestRetryDelayFollowsDurable"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/jetstream", Test: "TestPublishRequiresStableIdentity"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/jobs", Test: "TestServeWithRejectsInvalidConfigAndNilHooks"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/mail/worker", Test: "TestWorkerValidation"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/outbox/record", Test: "TestPublicationMessage"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/postgres", Test: "TestCommitOutcome"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/recovery", Test: "TestLoadOneConfiguration"},
			adoptiontest.RequiredTest{Package: module + "/internal/platform/redis/display", Test: "TestFreshBoundaries"},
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

	for _, pkg := range selected.tests.Packages {
		rel := strings.TrimPrefix(pkg, selected.module+"/")
		allowed := rel == "internal/platform/endpoint" ||
			rel == "internal/platform/runtime" ||
			strings.HasPrefix(rel, "internal/platform/runtime/") ||
			rel == "internal/platform/web" ||
			strings.HasPrefix(rel, standaloneProductApp+"/")
		if !allowed {
			t.Fatalf("selected product executed unexpected package %s", pkg)
		}
	}

	fullTests := make(map[adoptiontest.RequiredTest]bool, len(full.tests.Tests))
	for _, test := range full.tests.Tests {
		relPkg := strings.TrimPrefix(test.Package, full.module+"/")
		fullTests[adoptiontest.RequiredTest{Package: relPkg, Test: test.Test}] = true
	}
	for _, test := range selected.tests.Tests {
		relPkg := strings.TrimPrefix(test.Package, selected.module+"/")
		key := adoptiontest.RequiredTest{Package: relPkg, Test: test.Test}
		if !fullTests[key] {
			t.Fatalf("full product missed test executed in selected product: %s.%s", key.Package, key.Test)
		}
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
		"internal/platform/recovery",
		"internal/platform/redis",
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

func verifyStandaloneProcess(t *testing.T, product *adoptedStandalone, minValue int32, wantNoSniff string) {
	t.Helper()
	missingCmd := exec.CommandContext(t.Context(), product.bin)
	missingCmd.Dir = product.dir
	missingCmd.Env = strippedStandaloneEnv(t)
	if out, err := missingCmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "standalone failed to start or close") {
		t.Fatalf("%s without -f got err=%v out=%q, want startup failure", product.name, err, out)
	}

	addr := freeLoopbackAddr(t)
	cfgRel := filepath.Join(standaloneProductApp, "etc", "standalone.yaml")
	cfgPath := filepath.Join(product.dir, cfgRel)
	write(t, cfgPath, []byte(fmt.Sprintf("Profile: local\nListenOn: %s\nTimeoutMillis: 1000\nMaxConcurrent: 32\nMaxBytes: 4096\n", addr)))

	proc := startStandaloneProc(t, product.bin, product.dir, cfgRel, "http://"+addr)
	assertHTTPStatus(t, "http://"+addr+"/livez", http.StatusOK)
	assertHTTPStatus(t, "http://"+addr+"/readyz", http.StatusOK)

	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()

	assertDoubleOK(t, client, "http://"+addr+"/v1/double", minValue, int64(minValue)*2)
	assertDoubleOK(t, client, "http://"+addr+"/v1/double", minValue+5, int64(minValue+5)*2)
	assertProblemResponse(t, client, "http://"+addr+"/v1/double", "application/json", fmt.Sprintf(`{"value":%d}`, minValue-1), http.StatusBadRequest, "invalid_request", wantNoSniff)
	assertProblemResponse(t, client, "http://"+addr+"/v1/double", "application/json", `{}`, http.StatusBadRequest, "invalid_request", wantNoSniff)
	assertProblemResponse(t, client, "http://"+addr+"/v1/double", "application/json", fmt.Sprintf(`{"value":%d,"extra":1}`, minValue+1), http.StatusBadRequest, "invalid_request", wantNoSniff)
	assertProblemResponse(t, client, "http://"+addr+"/v1/double", "application/json; charset=utf-8; charset=utf-8", fmt.Sprintf(`{"value":%d}`, minValue+1), http.StatusUnsupportedMediaType, "unsupported_media_type", wantNoSniff)

	stopStandaloneProc(t, proc, product.name+"-standalone")
}

func verifySharedFixAndSelectivePort(t *testing.T, full, selected *adoptedStandalone) {
	t.Helper()
	addTripleService(t, full)
	applyDoubleLowerBound(t, filepath.Join(full.dir, standaloneProductApp), full.module, 10)

	tripleBin := filepath.Join(filepath.Dir(full.bin), "triple-full")
	run(t, full.dir, "go", "build", "-mod=readonly", "-o", tripleBin, "./services/triple/cmd/triple")
	verifyTripleProcess(t, full.dir, tripleBin, "")

	applyNoSniffProblemTest(t, full.dir)
	applyNoSniffProblemFix(t, full.dir)

	adoptiontest.RunGoTest(t, full.dir, []string{"-mod=readonly", "-race", "-count=1", "./internal/platform/web", "./" + standaloneProductApp + "/...", "./services/triple/..."},
		adoptiontest.RequiredTest{Package: full.module + "/internal/platform/web", Test: "TestProblemSetsNoSniffHeader"},
		adoptiontest.RequiredTest{Package: full.module + "/" + standaloneProductApp + "/internal/handler", Test: "TestHTTPOperation"},
		adoptiontest.RequiredTest{Package: full.module + "/" + standaloneProductApp + "/internal/handler", Test: "TestDoubleLowerBound"},
	)

	run(t, full.dir, "go", "build", "-mod=readonly", "-o", full.bin, "./"+standaloneProductApp+"/cmd/standalone")
	run(t, full.dir, "go", "build", "-mod=readonly", "-o", tripleBin, "./services/triple/cmd/triple")
	verifyStandaloneProcess(t, full, 10, "nosniff")
	verifyTripleProcess(t, full.dir, tripleBin, "nosniff")

	applyNoSniffProblemTest(t, selected.dir)
	redCmd := exec.CommandContext(t.Context(), "go", "test", "-json", "-mod=readonly", "-count=1", "-run", "^TestProblemSetsNoSniffHeader$", "./internal/platform/web")
	redCmd.Dir = selected.dir
	redCmd.Env = isolatedEnv()
	var redStdout, redStderr bytes.Buffer
	redCmd.Stdout = &redStdout
	redCmd.Stderr = &redStderr
	redRunErr := redCmd.Run()
	redVerifyErr := adoptiontest.VerifyGoTest(redStdout.Bytes(), redStderr.Bytes(), redRunErr,
		adoptiontest.RequiredTest{Package: selected.module + "/internal/platform/web", Test: "TestProblemSetsNoSniffHeader"},
	)
	if redVerifyErr == nil || !strings.Contains(redVerifyErr.Error(), "failed tests: [{"+selected.module+"/internal/platform/web TestProblemSetsNoSniffHeader}]") {
		t.Fatalf("ported regression test did not fail before porting fix into selected product: err=%v", redVerifyErr)
	}

	applyNoSniffProblemFix(t, selected.dir)
	adoptiontest.RunGoTest(t, selected.dir, []string{"-mod=readonly", "-race", "-count=1", "./..."},
		adoptiontest.RequiredTest{Package: selected.module + "/internal/platform/web", Test: "TestProblemSetsNoSniffHeader"},
		adoptiontest.RequiredTest{Package: selected.module + "/" + standaloneProductApp + "/internal/handler", Test: "TestHTTPOperation"},
		adoptiontest.RequiredTest{Package: selected.module + "/" + standaloneProductApp + "/internal/handler", Test: "TestDoubleLowerBound"},
	)

	run(t, selected.dir, "go", "build", "-mod=readonly", "-o", selected.bin, "./"+standaloneProductApp+"/cmd/standalone")
	verifyStandaloneProcess(t, selected, 0, "nosniff")
}

func addTripleService(t *testing.T, full *adoptedStandalone) {
	t.Helper()
	src := fmt.Sprintf(`package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"

	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/httpx"

	"%s/internal/platform/runtime"
	"%s/internal/platform/web"
)

type config struct {
	local.Config
}

type tripleRequest struct {
	Value *int32 `+"`json:\"value\"`"+`
}

type tripleResponse struct {
	Result int64 `+"`json:\"result\"`"+`
}

func main() {
	file := flag.String("f", "", "triple configuration")
	flag.Parse()
	var c config
	if err := local.Load(*file, &c); err != nil {
		fmt.Fprintln(os.Stderr, "triple failed to start")
		os.Exit(1)
	}
	s, err := web.New("triple", c.Config, nil)
	if err != nil {
		fmt.Fprintln(os.Stderr, "triple failed to start")
		os.Exit(1)
	}
	defer s.Routes.Stop()
	s.Routes.AddRoutes([]rest.Route{{
		Method: http.MethodPost,
		Path:   "/v1/triple",
		Handler: func(w http.ResponseWriter, r *http.Request) {
			var req tripleRequest
			if !web.Decode(w, r, c.MaxBytes, &req) {
				return
			}
			if req.Value == nil {
				web.Problem(w, http.StatusBadRequest)
				return
			}
			httpx.OkJsonCtx(r.Context(), w, &tripleResponse{Result: int64(*req.Value) * 3})
		},
	}})
	if err := s.Serve(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, "triple failed to serve")
		os.Exit(1)
	}
}
`, full.module, full.module)
	write(t, filepath.Join(full.dir, "services", "triple", "cmd", "triple", "main.go"), []byte(src))
}

func verifyTripleProcess(t *testing.T, productDir, tripleBin, wantNoSniff string) {
	t.Helper()
	addr := freeLoopbackAddr(t)
	cfgRel := filepath.Join("services", "triple", "etc", "triple.yaml")
	write(t, filepath.Join(productDir, cfgRel), []byte(fmt.Sprintf("Profile: local\nListenOn: %s\nTimeoutMillis: 1000\nMaxConcurrent: 32\nMaxBytes: 4096\n", addr)))

	proc := startStandaloneProc(t, tripleBin, productDir, cfgRel, "http://"+addr)
	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()

	assertDoubleOK(t, client, "http://"+addr+"/v1/triple", 5, 15)
	assertProblemResponse(t, client, "http://"+addr+"/v1/triple", "application/json", `{}`, http.StatusBadRequest, "invalid_request", wantNoSniff)
	assertProblemResponse(t, client, "http://"+addr+"/v1/triple", "application/json; charset=utf-8; charset=utf-8", `{"value":5}`, http.StatusUnsupportedMediaType, "unsupported_media_type", wantNoSniff)
	stopStandaloneProc(t, proc, "full-triple")
}

func applyDoubleLowerBound(t *testing.T, serviceDir, module string, minValue int32) {
	t.Helper()
	logicSrc := fmt.Sprintf(`package logic

import (
	"context"
	"net/http"

	"%s/%s/internal/svc"
	"%s/%s/internal/types"
)

type DoubleLogic struct{}

func NewDoubleLogic(ctx context.Context, s *svc.ServiceContext) *DoubleLogic {
	return &DoubleLogic{}
}

type failure int

func (f failure) Error() string   { return http.StatusText(int(f)) }
func (f failure) HTTPStatus() int { return int(f) }

func (*DoubleLogic) Double(req *types.DoubleRequest) (*types.DoubleResponse, error) {
	if req.Value == nil || *req.Value < %d {
		return nil, failure(http.StatusBadRequest)
	}

	return &types.DoubleResponse{Result: int64(*req.Value) * 2}, nil
}
`, module, standaloneProductApp, module, standaloneProductApp, minValue)
	write(t, filepath.Join(serviceDir, "internal", "logic", "doublelogic.go"), []byte(logicSrc))

	testSrc := fmt.Sprintf(`package handler

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"%s/%s/internal/svc"
)

func TestHTTPOperation(t *testing.T) {
	s := &svc.ServiceContext{}
	s.Config.MaxBytes = 4096
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/double", strings.NewReader(fmt.Sprintf(`+"`{\"value\":%%d}`"+`, %d)))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	DoubleHandler(s)(w, req)

	want := fmt.Sprintf(`+"`{\"result\":%%d}`"+`, %d)
	if got := strings.TrimSpace(w.Body.String()); w.Code != http.StatusOK || got != want {
		t.Fatalf("POST /v1/double: got %%d %%s, want 200 %%s", w.Code, got, want)
	}
}

func TestDoubleLowerBound(t *testing.T) {
	s := &svc.ServiceContext{}
	s.Config.MaxBytes = 4096

	atBoundary := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/double", strings.NewReader(fmt.Sprintf(`+"`{\"value\":%%d}`"+`, %d)))
	atBoundary.Header.Set("Content-Type", "application/json")
	wOK := httptest.NewRecorder()
	DoubleHandler(s)(wOK, atBoundary)
	wantBoundary := fmt.Sprintf(`+"`{\"result\":%%d}`"+`, %d)
	if got := strings.TrimSpace(wOK.Body.String()); wOK.Code != http.StatusOK || got != wantBoundary {
		t.Fatalf("boundary POST /v1/double: got %%d %%s, want 200 %%s", wOK.Code, got, wantBoundary)
	}

	belowBoundary := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/double", strings.NewReader(fmt.Sprintf(`+"`{\"value\":%%d}`"+`, %d)))
	belowBoundary.Header.Set("Content-Type", "application/json")
	wBad := httptest.NewRecorder()
	DoubleHandler(s)(wBad, belowBoundary)
	if wBad.Code != http.StatusBadRequest || wBad.Header().Get("Content-Type") != "application/problem+json" {
		t.Fatalf("below boundary POST /v1/double: got %%d %%s %%s, want 400 problem+json", wBad.Code, wBad.Header().Get("Content-Type"), wBad.Body.String())
	}
}
`, module, standaloneProductApp, minValue+5, int64(minValue+5)*2, minValue, int64(minValue)*2, minValue-1)
	write(t, filepath.Join(serviceDir, "internal", "handler", "operation_test.go"), []byte(testSrc))
}

func applyNoSniffProblemFix(t *testing.T, productDir string) {
	t.Helper()
	path := filepath.Join(productDir, "internal", "platform", "web", "json.go")
	raw := string(read(t, path))
	const target = "\tw.Header().Set(\"Content-Type\", \"application/problem+json\")\n"
	const replacement = "\tw.Header().Set(\"Content-Type\", \"application/problem+json\")\n\tw.Header().Set(\"X-Content-Type-Options\", \"nosniff\")\n"
	if strings.Count(raw, target) != 1 {
		t.Fatalf("expected single problem Content-Type write in %s", path)
	}
	write(t, path, []byte(strings.Replace(raw, target, replacement, 1)))
}

func applyNoSniffProblemTest(t *testing.T, productDir string) {
	t.Helper()
	path := filepath.Join(productDir, "internal", "platform", "web", "json_test.go")
	raw := string(read(t, path))
	const addition = `
func TestProblemSetsNoSniffHeader(t *testing.T) {
	w := httptest.NewRecorder()
	web.Problem(w, http.StatusBadRequest)
	if got := w.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("X-Content-Type-Options = %q, want nosniff", got)
	}
}
`
	write(t, path, []byte(raw+addition))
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

	var header strings.Builder
	for line := range strings.Lines(string(read(t, filepath.Join(dir, "go.mod")))) {
		if strings.HasPrefix(line, "module ") || strings.HasPrefix(line, "go ") {
			header.WriteString(line)
		}
	}
	write(t, filepath.Join(stage, "go.mod"), []byte(header.String()))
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
	out := make([]string, 0, len(mods))
	for _, m := range mods {
		if m == module {
			continue
		}
		out = append(out, m)
	}
	slices.Sort(out)
	return out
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

type standaloneProc struct {
	cmd  *exec.Cmd
	logs *syncBuffer
	done bool
}

func startStandaloneProc(t *testing.T, binary, workdir, cfgFile, baseURL string) *standaloneProc {
	t.Helper()
	logs := &syncBuffer{}
	cmd := exec.CommandContext(t.Context(), binary, "-f", cfgFile)
	cmd.Dir = workdir
	cmd.Env = strippedStandaloneEnv(t)
	cmd.Stdout, cmd.Stderr = logs, logs
	check(t, cmd.Start())
	p := &standaloneProc{cmd: cmd, logs: logs}
	t.Cleanup(func() {
		if !p.done {
			_ = p.cmd.Process.Signal(syscall.SIGTERM)
			_ = p.cmd.Wait()
		}
	})

	client := &http.Client{Timeout: 500 * time.Millisecond}
	defer client.CloseIdleConnections()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(25 * time.Millisecond) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/readyz", http.NoBody)
		check(t, err)
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return p
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("standalone binary %s did not become ready:\n%s", binary, logs.String())
		}
	}
}

func stopStandaloneProc(t *testing.T, p *standaloneProc, label string) {
	t.Helper()
	check(t, p.cmd.Process.Signal(syscall.SIGTERM))
	err := p.cmd.Wait()
	p.done = true
	if err != nil {
		t.Fatalf("%s did not drain cleanly: %v\n%s", label, err, p.logs.String())
	}
}

func assertHTTPStatus(t *testing.T, url string, wantStatus int) {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second}
	defer client.CloseIdleConnections()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
	check(t, err)
	resp, err := client.Do(req)
	check(t, err)
	defer resp.Body.Close()
	if resp.StatusCode != wantStatus {
		t.Fatalf("GET %s = %d, want %d", url, resp.StatusCode, wantStatus)
	}
}

func assertDoubleOK(t *testing.T, client *http.Client, url string, input int32, want int64) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader(fmt.Sprintf(`{"value":%d}`, input)))
	check(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	check(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	check(t, err)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST %s (%d) = %d body=%s, want 200", url, input, resp.StatusCode, raw)
	}
	var out struct {
		Result int64 `json:"result"`
	}
	check(t, json.Unmarshal(raw, &out))
	if out.Result != want {
		t.Fatalf("POST %s (%d) result=%d, want %d", url, input, out.Result, want)
	}
}

func assertProblemResponse(t *testing.T, client *http.Client, url, contentType, body string, wantStatus int, wantCode, wantNoSniff string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader(body))
	check(t, err)
	req.Header.Set("Content-Type", contentType)
	resp, err := client.Do(req)
	check(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	check(t, err)
	if resp.StatusCode != wantStatus || resp.Header.Get("Content-Type") != "application/problem+json" {
		t.Fatalf("POST %s (%s) = %d ct=%q body=%s, want %d application/problem+json", url, body, resp.StatusCode, resp.Header.Get("Content-Type"), raw, wantStatus)
	}
	if got := resp.Header.Get("X-Content-Type-Options"); got != wantNoSniff {
		t.Fatalf("POST %s (%s) X-Content-Type-Options = %q, want %q", url, body, got, wantNoSniff)
	}
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
	}
	check(t, json.Unmarshal(raw, &problem))
	if problem.Status != wantStatus || problem.Code != wantCode {
		t.Fatalf("POST %s (%s) problem=%+v, want status=%d code=%q", url, body, problem, wantStatus, wantCode)
	}
}
