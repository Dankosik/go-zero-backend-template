package main

import (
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
	"slices"
	"strings"

	"golang.org/x/mod/modfile"
)

const suiteTagList = "integration,keycloak,typescript"

var (
	bannedModules = []string{
		"github.com/gogo/protobuf",
		"github.com/golang/protobuf",
		"github.com/json-iterator/go",
		"github.com/modern-go/concurrent",
		"github.com/modern-go/reflect2",
		"github.com/pkg/errors",
		"github.com/zeromicro/go-zero",
		"go.uber.org/zap",
	}
	bannedDirectModules = []string{
		"github.com/golang-jwt/jwt/v4",
		"github.com/google/uuid",
		"github.com/prometheus/client_golang",
		"go.uber.org/atomic",
		"go.uber.org/multierr",
	}
	forbiddenLocalServingDeps = []string{
		"internal/platform/mail/template",
		"internal/platform/mail/worker",
		"internal/platform/mail/resend",
		"internal/platform/mail/resendworker",
		"internal/platform/mail/smtp",
		"examples/payments/worker",
	}
	servingCommands = []string{
		"examples/notes/cmd/notes",
		"examples/standalone/cmd/standalone",
		"examples/invitations/events/cmd/mail-source",
		"examples/rpc/calculations/cmd/calculations",
		"examples/rpc/catalog/cmd/catalog",
		"examples/rpc/quotes/cmd/quotes",
		"examples/rpc/rates/cmd/rates",
	}
	backgroundSuffixes = []string{"/cmd/worker", "/cmd/relay", "/cmd/subscriber", "-worker", "-jobs"}
	suiteTags          = strings.Split(suiteTagList, ",")
	platformTags       = []string{"unix", "linux", "darwin"}
)

type listedPackage struct {
	ImportPath string   `json:"ImportPath"`
	ForTest    string   `json:"ForTest"`
	Imports    []string `json:"Imports"`
	Deps       []string `json:"Deps"`
}

func main() {
	if err := run(context.Background()); err != nil {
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
	modulePrefix, err := checkGoMod("go.mod", modData)
	if err != nil {
		return err
	}
	for _, target := range [][]string{nil, {"GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0", "GOFLAGS="}} {
		if err := checkTarget(ctx, modulePrefix, target); err != nil {
			return err
		}
	}
	return nil
}

func checkTarget(ctx context.Context, modulePrefix string, target []string) error {
	label := "host"
	if len(target) > 0 {
		label = strings.Join(target, " ")
	}
	cmd := exec.CommandContext(ctx, "go", "list", "-tags="+suiteTagList, "-deps", "-test",
		"-json=ImportPath,ForTest,Imports,Deps", "./internal/...", "./examples/...")
	cmd.Env = append(os.Environ(), target...)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("go list (%s): %w", label, err)
	}
	if modulePrefix == "" {
		return fmt.Errorf("go list (%s): go.mod: missing module declaration", label)
	}
	dec := jsontext.NewDecoder(bytes.NewReader(out))
	for {
		var pkg listedPackage
		err := json.UnmarshalDecode(dec, &pkg)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("decode go list (%s): %w", label, err)
		}
		if err := checkPackage(modulePrefix, pkg); err != nil {
			return fmt.Errorf("%s: %w", label, err)
		}
	}
}

func checkPackage(modulePrefix string, pkg listedPackage) error {
	name, _, _ := strings.Cut(pkg.ImportPath, " [")
	if name == pkg.ForTest+"_test" {
		name = pkg.ForTest
	}
	from, ok := strings.CutPrefix(name, modulePrefix)
	if !ok || strings.HasSuffix(from, ".test") {
		return nil
	}
	if err := checkExampleImports(modulePrefix, pkg.ImportPath, from, pkg.Imports); err != nil {
		return err
	}
	if pkg.ForTest != "" {
		return nil
	}
	if err := checkCommandDeps(modulePrefix, name, from, pkg.Deps); err != nil {
		return err
	}
	return checkRuntimeDeps(modulePrefix, name, from, pkg.Deps)
}

func checkExampleImports(modulePrefix, importPath, from string, imports []string) error {
	example, ok := strings.CutPrefix(from, "examples/")
	if !ok || strings.Contains(example+"/", "/integration/") {
		return nil
	}
	owner, _, _ := strings.Cut(example, "/")
	for _, imp := range imports {
		imported, _, _ := strings.Cut(imp, " [")
		to, ok := strings.CutPrefix(imported, modulePrefix)
		if !ok {
			continue
		}
		if strings.Contains(to+"/", "/integration/") {
			return fmt.Errorf("%s imports %s: example packages outside integration cannot import integration packages", importPath, imp)
		}
		otherExample, ok := strings.CutPrefix(to, "examples/")
		if !ok {
			continue
		}
		other, _, _ := strings.Cut(otherExample, "/")
		if owner != other &&
			!strings.HasPrefix(to, "examples/rpc/gen/") &&
			!strings.HasPrefix(to, "examples/payments/events/gen/") {
			return fmt.Errorf("%s imports %s: example packages cannot import another example's implementation", importPath, imp)
		}
	}
	return nil
}

func checkCommandDeps(modulePrefix, name, from string, deps []string) error {
	if !strings.Contains(from, "/cmd/") {
		return nil
	}
	serving := isServingCommand(from)
	if !strings.Contains(from, "/integration/") && !strings.HasSuffix(from, "/cmd/migrate") &&
		!serving && !isBackgroundCommand(from) {
		return fmt.Errorf("unclassified command %s", name)
	}
	for _, dep := range deps {
		if !strings.HasSuffix(from, "/cmd/migrate") && matchesPrefix(dep, "github.com/pressly/goose") {
			return fmt.Errorf("%s links %s: only migration commands may link Goose", name, dep)
		}
		if !serving {
			continue
		}
		depRel, local := strings.CutPrefix(dep, modulePrefix)
		if matchesPrefix(dep, "github.com/nats-io/nats.go") || (local && matchesPrefix(depRel, forbiddenLocalServingDeps...)) {
			return fmt.Errorf("%s links %s: serving commands cannot link background dependencies", name, dep)
		}
	}
	return nil
}

func checkRuntimeDeps(modulePrefix, name, from string, deps []string) error {
	testSupport := isPlatformTestHelper(from) || strings.HasPrefix(from, "tests/")
	for _, dep := range deps {
		if matchesPrefix(dep, bannedModules...) {
			return fmt.Errorf("%s links %s: banned module dependency", name, dep)
		}
		if testSupport {
			continue
		}
		if dep == "testing" {
			return fmt.Errorf("%s links %s: only test support packages may link testing", name, dep)
		}
		if depRel, ok := strings.CutPrefix(dep, modulePrefix); ok && isPlatformTestHelper(depRel) {
			return fmt.Errorf("%s links %s: only test support packages may link platform test helpers", name, dep)
		}
	}
	return nil
}

func isPlatformTestHelper(rel string) bool {
	return strings.HasPrefix(rel, "internal/platform/") && strings.HasSuffix(path.Base(rel), "test")
}

func isServingCommand(from string) bool {
	return strings.HasSuffix(from, "/cmd/api") || slices.Contains(servingCommands, from)
}

func isBackgroundCommand(from string) bool {
	if from == "examples/messaging/audit/cmd/audit" {
		return true
	}
	return slices.ContainsFunc(backgroundSuffixes, func(suffix string) bool {
		return strings.HasSuffix(from, suffix)
	})
}

func checkGoMod(modPath string, data []byte) (string, error) {
	f, err := modfile.Parse(modPath, data, nil)
	if err != nil {
		return "", err
	}
	var errs []error
	for _, req := range f.Require {
		p := req.Mod.Path
		if matchesPrefix(p, bannedModules...) {
			errs = append(errs, fmt.Errorf("%s: forbidden module %s", modPath, p))
		} else if !req.Indirect && matchesPrefix(p, bannedDirectModules...) {
			errs = append(errs, fmt.Errorf("%s: forbidden direct module %s", modPath, p))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return "", err
	}
	if f.Module == nil || f.Module.Mod.Path == "" {
		return "", nil
	}
	return f.Module.Mod.Path + "/", nil
}

func matchesPrefix(p string, prefixes ...string) bool {
	for _, prefix := range prefixes {
		if p == prefix || strings.HasPrefix(p, prefix+"/") {
			return true
		}
	}
	return false
}

func checkGoTree(dir *os.Root) error {
	var errs []error
	walkErr := fs.WalkDir(dir.FS(), ".", func(p string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if name := entry.Name(); name != "." && (strings.HasPrefix(name, ".") || name == "vendor" || name == "node_modules") {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(entry.Name(), ".go") {
			return nil
		}
		data, err := dir.ReadFile(p)
		if err != nil {
			errs = append(errs, err)
			return nil
		}
		if err := checkGoComments(p, data); err != nil {
			errs = append(errs, err)
		}
		if strings.HasSuffix(entry.Name(), "_test.go") {
			if err := checkTestFileBuildTags(p, data); err != nil {
				errs = append(errs, err)
			}
		}
		return nil
	})
	return errors.Join(append(errs, walkErr)...)
}

func checkGoComments(p string, data []byte) error {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, p, data, parser.ParseComments)
	if err != nil {
		return fmt.Errorf("%s: %w", p, err)
	}
	if ast.IsGenerated(f) {
		return nil
	}
	var errs []error
	for _, group := range f.Comments {
		for _, comment := range group.List {
			if allowedGoComment(comment.Text) {
				continue
			}
			pos := fset.Position(comment.Pos())
			errs = append(errs, fmt.Errorf("%s:%d: non-directive comment not allowed in handwritten Go", pos.Filename, pos.Line))
		}
	}
	return errors.Join(errs...)
}

func allowedGoComment(text string) bool {
	return strings.HasPrefix(text, "//go:") || strings.HasPrefix(text, "//nolint:")
}

func checkTestFileBuildTags(p string, data []byte) error {
	lineNum := 0
	for raw := range bytes.Lines(data) {
		lineNum++
		line := strings.TrimSpace(string(raw))
		if line == "" {
			continue
		}
		if constraint.IsPlusBuild(line) {
			return fmt.Errorf("%s:%d: use //go:build instead of // +build", p, lineNum)
		}
		if constraint.IsGoBuild(line) {
			expr, err := constraint.Parse(line)
			if err != nil {
				return fmt.Errorf("%s:%d: invalid build tag: %w", p, lineNum, err)
			}
			if err := checkBuildExpr(p, lineNum, expr); err != nil {
				return err
			}
			continue
		}
		if !strings.HasPrefix(line, "//") {
			break
		}
	}
	return nil
}

func checkBuildExpr(p string, lineNum int, expr constraint.Expr) error {
	switch e := expr.(type) {
	case *constraint.AndExpr:
		return errors.Join(checkBuildExpr(p, lineNum, e.X), checkBuildExpr(p, lineNum, e.Y))
	case *constraint.OrExpr:
		return errors.Join(checkBuildExpr(p, lineNum, e.X), checkBuildExpr(p, lineNum, e.Y))
	case *constraint.NotExpr:
		return checkBuildExpr(p, lineNum, e.X)
	case *constraint.TagExpr:
		if !slices.Contains(suiteTags, e.Tag) && !slices.Contains(platformTags, e.Tag) {
			return fmt.Errorf("%s:%d: unregistered test build tag %q", p, lineNum, e.Tag)
		}
		return nil
	default:
		return fmt.Errorf("%s:%d: unexpected build constraint %T", p, lineNum, expr)
	}
}
