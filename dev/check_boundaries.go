package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"go/ast"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"strings"

	"golang.org/x/mod/modfile"
)

const module = "example.com/backend/"

func main() {
	ctx := context.Background()
	if err := run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	root, err := os.OpenRoot(".")
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()

	if err := checkGoTree(root); err != nil {
		return err
	}
	modData, err := root.ReadFile("go.mod")
	if err != nil {
		return err
	}
	if err := checkGoMod("go.mod", modData); err != nil {
		return err
	}
	for _, target := range [][]string{nil, {"GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0"}} {
		if err := check(ctx, target); err != nil {
			return err
		}
	}
	return nil
}

type listedPackage struct {
	ImportPath string   `json:"ImportPath"`
	ForTest    string   `json:"ForTest"`
	Imports    []string `json:"Imports"`
	Deps       []string `json:"Deps"`
}

func check(ctx context.Context, target []string) error {
	cmd := exec.CommandContext(ctx, "go", "list", "-tags=integration,keycloak", "-deps", "-test",
		"-json=ImportPath,ForTest,Imports,Deps", "./internal/...", "./examples/...")
	cmd.Env = append(os.Environ(), target...)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return err
	}
	dec := jsontext.NewDecoder(bytes.NewReader(out))
	for {
		var pkg listedPackage
		err := json.UnmarshalDecode(dec, &pkg)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := checkPackage(pkg); err != nil {
			return err
		}
	}
}

func checkPackage(pkg listedPackage) error {
	name, _, _ := strings.Cut(pkg.ImportPath, " [")
	if name == pkg.ForTest+"_test" {
		name = pkg.ForTest
	}
	from, ok := strings.CutPrefix(name, module)
	if !ok || strings.HasSuffix(from, ".test") {
		return nil
	}
	for _, imp := range pkg.Imports {
		imported, _, _ := strings.Cut(imp, " [")
		to, ok := strings.CutPrefix(imported, module)
		if ok && (forbidden(from, to) || (pkg.ForTest == "" && !isTestSupport(from) && isPlatformTestHelper(to))) {
			return fmt.Errorf("%s imports %s", pkg.ImportPath, imp)
		}
	}
	if pkg.ForTest != "" {
		return nil
	}
	if err := checkCommandDeps(name, from, pkg.Deps); err != nil {
		return err
	}
	return checkRuntimeDeps(name, from, pkg.Deps)
}

func checkCommandDeps(name, from string, deps []string) error {
	if strings.Contains(from, "/cmd/") && !strings.Contains(from, "/integration/") &&
		!strings.HasSuffix(from, "/cmd/migrate") && !isServingCommand(from) && !isBackgroundCommand(from) {
		return fmt.Errorf("unclassified command %s", name)
	}
	if strings.Contains(from, "/cmd/") && !strings.HasSuffix(from, "/cmd/migrate") {
		for _, dep := range deps {
			if strings.HasPrefix(dep, "github.com/pressly/goose/") {
				return fmt.Errorf("%s links %s", name, dep)
			}
		}
	}
	if isServingCommand(from) {
		for _, dep := range deps {
			if isForbiddenServingDep(dep) {
				return fmt.Errorf("%s links %s", name, dep)
			}
		}
	}
	return nil
}

func isForbiddenServingDep(dep string) bool {
	for _, prefix := range []string{
		"github.com/pressly/goose/",
		"github.com/nats-io/nats.go",
		module + "internal/platform/jobs/repair",
		module + "internal/platform/mail/template",
		module + "internal/platform/mail/worker",
		module + "internal/platform/mail/resend",
		module + "internal/platform/mail/recover",
		module + "internal/platform/providerhttp",
		module + "examples/payments/worker",
		module + "examples/payments/httpprovider",
		module + "examples/payments/provider",
		module + "examples/payments/recover",
	} {
		if strings.HasPrefix(dep, prefix) {
			return true
		}
	}
	return false
}

func checkRuntimeDeps(name, from string, deps []string) error {
	hasRecovery := name == module+"internal/platform/recovery" || name == module+"internal/platform/runtime/safelog"
	hasProc := false
	testSupport := isTestSupport(from)
	for _, dep := range deps {
		if isBannedModule(dep) {
			return fmt.Errorf("%s links %s", name, dep)
		}
		if !testSupport {
			if dep == "testing" {
				return fmt.Errorf("%s links %s", name, dep)
			}
			if depRel, ok := strings.CutPrefix(dep, module); ok && isPlatformTestHelper(depRel) {
				return fmt.Errorf("%s links %s", name, dep)
			}
		}
		if dep == module+"internal/platform/recovery" {
			hasRecovery = true
		}
		if dep == "github.com/zeromicro/go-zero/core/proc" {
			hasProc = true
		}
	}
	if hasRecovery && hasProc {
		return fmt.Errorf("%s links github.com/zeromicro/go-zero/core/proc", name)
	}
	return nil
}

func isTestSupport(rel string) bool {
	return isPlatformTestHelper(rel) || strings.HasPrefix(rel, "tests/")
}

func isPlatformTestHelper(rel string) bool {
	return strings.HasPrefix(rel, "internal/platform/") && strings.HasSuffix(path.Base(rel), "test")
}

func checkGoMod(path string, data []byte) error {
	f, err := modfile.Parse(path, data, nil)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	var errs []error
	for _, req := range f.Require {
		modPath := req.Mod.Path
		if isBannedModule(modPath) {
			errs = append(errs, fmt.Errorf("%s: forbidden module %s", path, modPath))
		} else if !req.Indirect && isBannedDirectModule(modPath) {
			errs = append(errs, fmt.Errorf("%s: forbidden direct module %s", path, modPath))
		}
	}
	return errors.Join(errs...)
}

func isBannedModule(path string) bool {
	return matchesModulePrefix(path,
		"github.com/alicebob/miniredis",
		"github.com/gogo/protobuf",
		"github.com/golang/protobuf",
		"github.com/json-iterator/go",
		"github.com/modern-go/concurrent",
		"github.com/modern-go/reflect2",
		"github.com/pkg/errors",
		"go.uber.org/zap",
	)
}

func isBannedDirectModule(path string) bool {
	return matchesModulePrefix(path,
		"github.com/golang-jwt/jwt/v4",
		"github.com/google/uuid",
		"github.com/prometheus/client_golang",
		"go.uber.org/atomic",
		"go.uber.org/multierr",
	)
}

func matchesModulePrefix(path string, prefixes ...string) bool {
	for _, prefix := range prefixes {
		if path == prefix || strings.HasPrefix(path, prefix+"/") {
			return true
		}
	}
	return false
}

func checkGoComments(path string, data []byte) error {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, path, data, parser.ParseComments)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	if ast.IsGenerated(f) {
		return nil
	}
	var errs []error
	for _, group := range f.Comments {
		for _, comment := range group.List {
			if allowedGoComment(comment.Text, comment.Pos() < f.Package) {
				continue
			}
			pos := fset.Position(comment.Pos())
			errs = append(errs, fmt.Errorf("%s:%d: non-directive comment not allowed in handwritten Go", pos.Filename, pos.Line))
		}
	}
	return errors.Join(errs...)
}

func allowedGoComment(text string, beforePackage bool) bool {
	if strings.HasPrefix(text, "//go:") || strings.HasPrefix(text, "//nolint:") {
		return true
	}
	return beforePackage && (strings.HasPrefix(text, "// Code scaffolded by goctl.") || strings.HasPrefix(text, "// goctl "))
}

func isServingCommand(from string) bool {
	if strings.HasSuffix(from, "/cmd/api") || strings.HasSuffix(from, "/producer") {
		return true
	}
	switch from {
	case "examples/notes/cmd/notes",
		"examples/standalone/cmd/standalone",
		"examples/invitations/events/cmd/mail-source",
		"examples/rpc/calculations/cmd/calculations",
		"examples/rpc/catalog/cmd/catalog",
		"examples/rpc/quotes/cmd/quotes",
		"examples/rpc/rates/cmd/rates":
		return true
	default:
		return false
	}
}

func isBackgroundCommand(from string) bool {
	if from == "examples/messaging/audit/cmd/audit" {
		return true
	}
	for _, suffix := range []string{
		"/cmd/worker",
		"/cmd/relay",
		"/cmd/subscriber",
		"-worker",
		"-jobs",
		"-recover",
		"-redrive",
		"-reconcile",
		"-repair",
	} {
		if strings.HasSuffix(from, suffix) {
			return true
		}
	}
	return false
}

func forbidden(from, to string) bool {
	if strings.HasPrefix(from, "internal/platform/") {
		return !strings.HasPrefix(to, "internal/platform/")
	}
	example, ok := strings.CutPrefix(from, "examples/")
	if !ok || strings.Contains(example+"/", "/integration/") {
		return false
	}
	if strings.HasPrefix(to, "tests/") || strings.HasPrefix(to, "dev/") || strings.Contains(to+"/", "/integration/") {
		return true
	}
	owner, _, _ := strings.Cut(example, "/")
	otherExample, ok := strings.CutPrefix(to, "examples/")
	if !ok {
		return false
	}
	other, _, _ := strings.Cut(otherExample, "/")
	return owner != other &&
		!strings.HasPrefix(to, "examples/rpc/gen/") &&
		!strings.HasPrefix(to, "examples/payments/events/gen/")
}

func checkGoTree(dir *os.Root) error {
	var errs []error
	walkErr := fs.WalkDir(dir.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			name := entry.Name()
			if name != "." && (strings.HasPrefix(name, ".") || name == "vendor" || name == "node_modules") {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(entry.Name(), ".go") {
			return nil
		}
		data, err := dir.ReadFile(path)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", path, err))
			return nil
		}
		if err := checkGoComments(path, data); err != nil {
			errs = append(errs, err)
		}
		if strings.HasSuffix(entry.Name(), "_test.go") {
			if err := checkTestFileBuildTags(path, data); err != nil {
				errs = append(errs, err)
			}
		}
		return nil
	})
	if walkErr != nil {
		errs = append(errs, walkErr)
	}
	return errors.Join(errs...)
}

func checkTestFileBuildTags(path string, data []byte) error {
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for lineNum := 1; scanner.Scan(); lineNum++ {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if constraint.IsPlusBuild(line) {
			return fmt.Errorf("%s:%d: use //go:build instead of // +build", path, lineNum)
		}
		if constraint.IsGoBuild(line) {
			expr, err := constraint.Parse(line)
			if err != nil {
				return fmt.Errorf("%s:%d: invalid build tag: %w", path, lineNum, err)
			}
			if err := checkBuildExpr(path, lineNum, expr); err != nil {
				return err
			}
			continue
		}
		if strings.HasPrefix(line, "//") {
			continue
		}
		break
	}
	return scanner.Err()
}

func checkBuildExpr(path string, lineNum int, expr constraint.Expr) error {
	switch e := expr.(type) {
	case *constraint.AndExpr:
		if err := checkBuildExpr(path, lineNum, e.X); err != nil {
			return err
		}
		return checkBuildExpr(path, lineNum, e.Y)
	case *constraint.OrExpr:
		if err := checkBuildExpr(path, lineNum, e.X); err != nil {
			return err
		}
		return checkBuildExpr(path, lineNum, e.Y)
	case *constraint.NotExpr:
		return checkBuildExpr(path, lineNum, e.X)
	case *constraint.TagExpr:
		if !allowedTestBuildTag(e.Tag) {
			return fmt.Errorf("%s:%d: unregistered test build tag %q", path, lineNum, e.Tag)
		}
		return nil
	default:
		return fmt.Errorf("%s:%d: unexpected build constraint %T", path, lineNum, expr)
	}
}

func allowedTestBuildTag(tag string) bool {
	switch tag {
	case "integration", "keycloak", "unix", "linux", "darwin":
		return true
	default:
		return false
	}
}
