package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/build/constraint"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"strings"
)

const module = "example.com/backend/"

func main() {
	ctx := context.Background()
	if err := checkTestBuildTags("."); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	for _, target := range [][]string{nil, {"GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0"}} {
		if err := check(ctx, target); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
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
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var pkg listedPackage
		err := dec.Decode(&pkg)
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
	for _, path := range pkg.Imports {
		imported, _, _ := strings.Cut(path, " [")
		to, ok := strings.CutPrefix(imported, module)
		if ok && forbidden(from, to) {
			return fmt.Errorf("%s imports %s", pkg.ImportPath, path)
		}
	}
	if pkg.ForTest != "" {
		return nil
	}
	if err := checkCommandDeps(name, from, pkg.Deps); err != nil {
		return err
	}
	return checkRuntimeDeps(name, pkg.Deps)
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

func checkRuntimeDeps(name string, deps []string) error {
	hasRecovery := name == module+"internal/platform/recovery" || name == module+"internal/platform/runtime/safelog"
	hasProc := false
	for _, dep := range deps {
		if strings.HasPrefix(dep, "github.com/alicebob/miniredis/") {
			return fmt.Errorf("%s links %s", name, dep)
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

func checkTestBuildTags(root string) error {
	dir, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	return fs.WalkDir(dir.FS(), ".", func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			name := entry.Name()
			if name != "." && (strings.HasPrefix(name, ".") || name == "vendor" || name == "node_modules") {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(entry.Name(), "_test.go") {
			return nil
		}
		return checkTestFileBuildTags(dir, path)
	})
}

func checkTestFileBuildTags(dir *os.Root, path string) error {
	file, err := dir.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	scanner := bufio.NewScanner(file)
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
