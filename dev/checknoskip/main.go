package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"maps"
	"os"
	"os/exec"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"example.com/backend/tests/fixtures/adoptiontest"
)

type listedPkg struct {
	ImportPath   string   `json:"ImportPath"`
	Dir          string   `json:"Dir"`
	GoFiles      []string `json:"GoFiles"`
	TestGoFiles  []string `json:"TestGoFiles"`
	XTestGoFiles []string `json:"XTestGoFiles"`
}

func (p listedPkg) allFiles() []string {
	files := make([]string, 0, len(p.GoFiles)+len(p.TestGoFiles)+len(p.XTestGoFiles))
	files = append(files, p.GoFiles...)
	files = append(files, p.TestGoFiles...)
	files = append(files, p.XTestGoFiles...)
	slices.Sort(files)
	return files
}

func (p listedPkg) hasTests() bool {
	return len(p.TestGoFiles) > 0 || len(p.XTestGoFiles) > 0
}

type shardPlan struct {
	extraArgs        []string
	requiredPackages []string
	requiredTests    []adoptiontest.RequiredTest
}

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, argv []string, stdout, stderr io.Writer) error {
	shard, args, err := parseCLI(argv)
	if err != nil {
		return err
	}
	module, err := listModule(ctx)
	if err != nil {
		return err
	}
	plan, err := planRun(ctx, shard, args, module)
	if err != nil {
		return err
	}

	cmdArgs := append([]string{"test", "-json"}, plan.extraArgs...)
	cmd := exec.CommandContext(ctx, "go", cmdArgs...) //nolint:gosec // G204: fixed go binary executing test flags from CLI
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	var stderrBuf bytes.Buffer
	cmd.Stderr = io.MultiWriter(stderr, &stderrBuf)
	if err := cmd.Start(); err != nil {
		return err
	}
	v := adoptiontest.NewEventVerifier(stdout)
	v.Read(stdoutPipe)
	runErr := cmd.Wait()

	res, err := finalizeVerification(v, stderrBuf.Bytes(), runErr, module, plan.requiredPackages, plan.requiredTests)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "%d tests and subtests passed, 0 skipped, %d packages without test files\n",
		len(res.Tests), len(res.EmptyPackages))
	return err
}

func planRun(ctx context.Context, shard string, args []string, module string) (shardPlan, error) {
	if shard == "" {
		var base map[string]listedPkg
		if slices.Contains(args, "./...") {
			var err error
			base, err = listPackages(ctx)
			if err != nil {
				return shardPlan{}, err
			}
		}
		return shardPlan{
			extraArgs:        args,
			requiredPackages: requiredPackagesForArgs(args, module, base),
		}, nil
	}
	base, err := listPackages(ctx)
	if err != nil {
		return shardPlan{}, err
	}
	integ, err := listPackages(ctx, "-tags=integration")
	if err != nil {
		return shardPlan{}, err
	}
	plan, err := resolveShard(shard, module, integrationPackages(module, base, integ), func(pkg string) ([]string, error) {
		return listPackageTests(ctx, "./"+pkg)
	})
	if err != nil {
		return shardPlan{}, err
	}
	plan.extraArgs = append(args, plan.extraArgs...)
	return plan, nil
}

func parseCLI(argv []string) (shard string, testArgs []string, err error) {
	if len(argv) >= 2 && argv[0] == "--shard" {
		shard = argv[1]
		if shard == "" {
			return "", nil, errors.New("empty --shard name")
		}
		argv = argv[2:]
	}
	if len(argv) < 3 || argv[0] != "--" || argv[1] != "go" || argv[2] != "test" {
		return "", nil, errors.New("usage: checknoskip [--shard NAME] -- go test [flags] [packages...]")
	}
	return shard, slices.Clone(argv[3:]), nil
}

func listModule(ctx context.Context) (string, error) {
	cmd := exec.CommandContext(ctx, "go", "list", "-m")
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("go list -m: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

func listPackages(ctx context.Context, extra ...string) (map[string]listedPkg, error) {
	cmdArgs := append([]string{"list"}, extra...)
	cmdArgs = append(cmdArgs, "-json=ImportPath,Dir,GoFiles,TestGoFiles,XTestGoFiles", "./...")
	cmd := exec.CommandContext(ctx, "go", cmdArgs...) //nolint:gosec // G204: fixed go list invocation with internal tag flags
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go %s: %w", strings.Join(cmdArgs, " "), err)
	}
	pkgs := map[string]listedPkg{}
	dec := jsontext.NewDecoder(bytes.NewReader(out))
	for {
		var p listedPkg
		err := json.UnmarshalDecode(dec, &p)
		if errors.Is(err, io.EOF) {
			return pkgs, nil
		}
		if err != nil {
			return nil, fmt.Errorf("decode go list output: %w", err)
		}
		pkgs[p.ImportPath] = p
	}
}

func listPackageTests(ctx context.Context, pkg string) ([]string, error) {
	cmd := exec.CommandContext(ctx, "go", "list", "-tags=integration", "-json=Dir,TestGoFiles,XTestGoFiles", pkg) //nolint:gosec // G204: fixed go list query for internal shard package
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go list %s: %w", pkg, err)
	}
	var info listedPkg
	if err := json.Unmarshal(out, &info); err != nil {
		return nil, fmt.Errorf("decode go list %s: %w", pkg, err)
	}
	files := make([]string, 0, len(info.TestGoFiles)+len(info.XTestGoFiles))
	files = append(files, info.TestGoFiles...)
	files = append(files, info.XTestGoFiles...)
	return extractTestFuncs(info.Dir, files)
}

func extractTestFuncs(dir string, filenames []string) ([]string, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()

	fset := token.NewFileSet()
	seen := map[string]struct{}{}
	for _, name := range filenames {
		src, err := root.ReadFile(name)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
		f, err := parser.ParseFile(fset, name, src, 0)
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w", name, err)
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || !isTestFunc(fn) {
				continue
			}
			seen[fn.Name.Name] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(seen)), nil
}

func isTestFunc(fn *ast.FuncDecl) bool {
	if fn.Recv != nil || fn.Type.Results != nil || fn.Type.Params == nil || len(fn.Type.Params.List) != 1 {
		return false
	}
	name := fn.Name.Name
	if !strings.HasPrefix(name, "Test") {
		return false
	}
	if len(name) > len("Test") {
		r, _ := utf8.DecodeRuneInString(name[len("Test"):])
		if unicode.IsLower(r) {
			return false
		}
	}
	param := fn.Type.Params.List[0]
	if len(param.Names) > 1 {
		return false
	}
	star, ok := param.Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	sel, ok := star.X.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	ident, ok := sel.X.(*ast.Ident)
	return ok && ident.Name == "testing" && sel.Sel.Name == "T"
}

func integrationPackages(module string, base, integ map[string]listedPkg) []string {
	prefix := module + "/"
	var out []string
	for importPath, pkg := range integ {
		if !pkg.hasTests() {
			continue
		}
		if basePkg, ok := base[importPath]; ok && slices.Equal(basePkg.allFiles(), pkg.allFiles()) {
			continue
		}
		out = append(out, strings.TrimPrefix(importPath, prefix))
	}
	slices.Sort(out)
	return out
}

type indexedShard struct {
	index int
	total int
}

func resolveShard(shard, module string, integPkgs []string, listTests func(pkg string) ([]string, error)) (shardPlan, error) {
	if s, ok, err := parseIndexedShard(shard, "adoption-"); ok || err != nil {
		if err != nil {
			return shardPlan{}, err
		}
		return selectTestShard(shard, module, "tests/adoption", s, 1, listTests)
	}
	if s, ok, err := parseIndexedShard(shard, "examples-invitations-"); ok || err != nil {
		if err != nil {
			return shardPlan{}, err
		}
		return selectTestShard(shard, module, "examples/invitations/integration", s, 2, listTests)
	}

	pred, flags, ok := packageShardSpec(shard)
	if !ok {
		return shardPlan{}, fmt.Errorf("unknown shard: %s", shard)
	}
	var chosen []string
	for _, p := range integPkgs {
		if pred(p) {
			chosen = append(chosen, p)
		}
	}
	if len(chosen) == 0 {
		return shardPlan{}, fmt.Errorf("shard %s matched no packages", shard)
	}
	extraArgs := make([]string, 0, len(flags)+len(chosen))
	extraArgs = append(extraArgs, flags...)
	for _, p := range chosen {
		extraArgs = append(extraArgs, "./"+p)
	}
	return shardPlan{
		extraArgs:        extraArgs,
		requiredPackages: chosen,
	}, nil
}

func parseIndexedShard(shard, prefix string) (indexedShard, bool, error) {
	rest, ok := strings.CutPrefix(shard, prefix)
	if !ok {
		return indexedShard{}, false, nil
	}
	left, right, ok := strings.Cut(rest, "/")
	if !ok {
		return indexedShard{}, false, nil
	}
	idx, err1 := strconv.Atoi(left)
	total, err2 := strconv.Atoi(right)
	if err1 != nil || err2 != nil || total < 1 || idx < 0 || idx >= total {
		return indexedShard{}, true, fmt.Errorf("invalid test shard: %s", shard)
	}
	return indexedShard{index: idx, total: total}, true, nil
}

var testWeights = map[string]map[string]int{
	"tests/adoption": {
		"TestInvitationObligations":          4,
		"TestStandaloneLibraryAdoptionModes": 4,
		"TestBookingAdoption":                3,
		"TestData":                           3,
		"TestInvitationsRollout":             3,
		"TestCache":                          2,
		"TestInvitationEventMailAdoption":    2,
		"TestInvitations":                    2,
		"TestInventoryPaymentsSagaAdoption":  2,
	},
	"examples/invitations/integration": {
		"TestEventMailQuarantineRedrive":                 3,
		"TestInvitationEventMailDelivery":                3,
		"TestInvitationMailDiagnosticSignalsAndRecovery": 3,
		"TestInvitationRelayRunnerLifecycle":             3,
	},
}

func balanceTestShards(tests []string, weights map[string]int, total int) [][]string {
	weight := func(name string) int {
		if w := weights[name]; w > 0 {
			return w
		}
		return 1
	}
	ordered := slices.Clone(tests)
	slices.SortFunc(ordered, func(a, b string) int {
		if c := cmp.Compare(weight(b), weight(a)); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
	buckets := make([][]string, total)
	loads := make([]int, total)
	for _, name := range ordered {
		best := 0
		for i := 1; i < total; i++ {
			if loads[i] < loads[best] || (loads[i] == loads[best] && len(buckets[i]) < len(buckets[best])) {
				best = i
			}
		}
		buckets[best] = append(buckets[best], name)
		loads[best] += weight(name)
	}
	for i := range buckets {
		slices.Sort(buckets[i])
	}
	return buckets
}

func selectTestShard(shard, module, pkg string, s indexedShard, parallel int, listTests func(string) ([]string, error)) (shardPlan, error) {
	tests, err := listTests(pkg)
	if err != nil {
		return shardPlan{}, err
	}
	selected := balanceTestShards(tests, testWeights[pkg], s.total)[s.index]
	if len(selected) == 0 {
		return shardPlan{}, fmt.Errorf("shard %s matched no tests in %s", shard, pkg)
	}
	quoted := make([]string, len(selected))
	reqTests := make([]adoptiontest.RequiredTest, len(selected))
	fullPkg := module + "/" + pkg
	for i, name := range selected {
		quoted[i] = regexp.QuoteMeta(name)
		reqTests[i] = adoptiontest.RequiredTest{Package: fullPkg, Test: name}
	}
	pattern := "^(" + strings.Join(quoted, "|") + ")$"
	return shardPlan{
		extraArgs:        []string{fmt.Sprintf("-parallel=%d", parallel), "-run", pattern, "./" + pkg},
		requiredPackages: []string{pkg},
		requiredTests:    reqTests,
	}, nil
}

func packageShardSpec(shard string) (pred func(string) bool, flags []string, ok bool) {
	hasPrefix := func(p, prefix string) bool {
		return p == prefix || strings.HasPrefix(p, prefix+"/")
	}
	isMessaging := func(p string) bool { return hasPrefix(p, "examples/messaging") }
	isMessagingAudit := func(p string) bool { return hasPrefix(p, "examples/messaging/audit") }
	isMessagingCore := func(p string) bool {
		return p == "examples/messaging/integration" || hasPrefix(p, "examples/messaging/projection")
	}
	isInvitations := func(p string) bool { return hasPrefix(p, "examples/invitations") }
	isPayments := func(p string) bool {
		return hasPrefix(p, "examples/payments") || hasPrefix(p, "examples/browser-confirm")
	}
	isE2EOrResilience := func(p string) bool {
		return hasPrefix(p, "tests/e2e") || hasPrefix(p, "tests/resilience")
	}

	switch shard {
	case "examples-messaging":
		return isMessaging, []string{"-parallel=2"}, true
	case "examples-messaging-audit":
		return isMessagingAudit, []string{"-parallel=2"}, true
	case "examples-messaging-core":
		return isMessagingCore, []string{"-parallel=2"}, true
	case "examples-messaging-orders":
		return func(p string) bool { return isMessaging(p) && !isMessagingAudit(p) && !isMessagingCore(p) },
			[]string{"-parallel=2"}, true
	case "examples-invitations":
		return isInvitations, []string{"-parallel=2"}, true
	case "examples-payments":
		return isPayments, []string{"-parallel=2"}, true
	case "examples-other":
		return func(p string) bool {
			return strings.HasPrefix(p, "examples/") && !isMessaging(p) && !isInvitations(p) && !isPayments(p)
		}, []string{"-p=1", "-parallel=1"}, true
	case "tests-e2e-and-resilience":
		return isE2EOrResilience, []string{"-parallel=2"}, true
	case "tests-and-platform":
		return func(p string) bool {
			return p != "tests/adoption" && !strings.HasPrefix(p, "examples/") && !isE2EOrResilience(p)
		}, []string{"-parallel=2"}, true
	default:
		return nil, nil, false
	}
}

func requiredPackagesForArgs(args []string, module string, base map[string]listedPkg) []string {
	req := map[string]struct{}{}
	prefix := module + "/"
	if slices.Contains(args, "./...") {
		for importPath, pkg := range base {
			rel, ok := strings.CutPrefix(importPath, prefix)
			if !ok {
				continue
			}
			if strings.HasPrefix(rel, "internal/platform/") &&
				(pkg.hasTests() || !strings.HasSuffix(path.Base(rel), "test")) {
				req[rel] = struct{}{}
			}
			if rel == "dev" || strings.HasPrefix(rel, "dev/") {
				req[rel] = struct{}{}
			}
		}
		req["tests/contract"] = struct{}{}
		req["examples/invitations/internal/svc"] = struct{}{}
		if hasBuildTag(args, "integration") {
			req["tests/adoption"] = struct{}{}
			req["tests/authentication"] = struct{}{}
			req["tests/e2e"] = struct{}{}
			req["tests/integration/jetstream"] = struct{}{}
		}
	}
	if hasBuildTag(args, "keycloak") {
		req["tests/authentication/keycloak"] = struct{}{}
	}
	return slices.Sorted(maps.Keys(req))
}

func hasBuildTag(args []string, tag string) bool {
	for i := range args {
		var raw string
		switch {
		case strings.HasPrefix(args[i], "-tags="):
			raw = strings.TrimPrefix(args[i], "-tags=")
		case strings.HasPrefix(args[i], "--tags="):
			raw = strings.TrimPrefix(args[i], "--tags=")
		case (args[i] == "-tags" || args[i] == "--tags") && i+1 < len(args):
			raw = args[i+1]
		default:
			continue
		}
		for part := range strings.FieldsFuncSeq(raw, func(r rune) bool { return r == ',' || unicode.IsSpace(r) }) {
			if part == tag {
				return true
			}
		}
	}
	return false
}

func finalizeVerification(
	v *adoptiontest.EventVerifier,
	stderr []byte,
	runErr error,
	module string,
	reqPkgs []string,
	reqTests []adoptiontest.RequiredTest,
) (adoptiontest.GoTestResult, error) {
	res, err := v.Verify(stderr, runErr, reqTests...)
	if err != nil {
		return adoptiontest.GoTestResult{}, err
	}
	executed := make(map[string]struct{}, len(res.Packages))
	prefix := module + "/"
	for _, pkg := range res.Packages {
		executed[strings.TrimPrefix(pkg, prefix)] = struct{}{}
	}
	var missing []string
	for _, pkg := range reqPkgs {
		if _, ok := executed[pkg]; !ok {
			missing = append(missing, pkg)
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return adoptiontest.GoTestResult{}, fmt.Errorf("missing required packages: %v", missing)
	}
	return res, nil
}
