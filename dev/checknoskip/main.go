package main

import (
	"bytes"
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
	"path/filepath"
	"slices"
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
	testArgs         []string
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

	cmdArgs := append([]string{"test", "-json"}, plan.testArgs...)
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
			testArgs:         args,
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
		info, ok := integ[module+"/"+pkg]
		if !ok {
			return nil, fmt.Errorf("missing integration package metadata for %s", pkg)
		}
		files := make([]string, 0, len(info.TestGoFiles)+len(info.XTestGoFiles))
		files = append(files, info.TestGoFiles...)
		files = append(files, info.XTestGoFiles...)
		return extractTestFuncs(info.Dir, files)
	})
	if err != nil {
		return shardPlan{}, err
	}
	plan.testArgs = append(args, plan.testArgs...)
	return plan, nil
}

// With --shard adoption-0/5 -- go test -tags=integration, planRun adds the
// adoption package and the flags that select the shard's tests.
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
			return nil, fmt.Errorf("decode go list output: go %s: %w", strings.Join(cmdArgs, " "), err)
		}
		pkgs[p.ImportPath] = p
	}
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
			return nil, fmt.Errorf("read in %s: %w", dir, err)
		}
		f, err := parser.ParseFile(fset, filepath.Join(dir, name), src, 0)
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w", filepath.Join(dir, name), err)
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
	if fn.Recv != nil || fn.Type.Results != nil || fn.Type.Params.NumFields() != 1 {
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
