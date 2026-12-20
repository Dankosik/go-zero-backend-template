package main

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
)

type platform struct {
	os, arch, cgo, output string
}

var (
	native = platform{runtime.GOOS, runtime.GOARCH, "", "out/bin"}
	linux  = platform{"linux", "amd64", "0", "out/linux"}
)

func imagePlatform(name string) (platform, error) {
	p := linux
	switch name {
	case "linux/amd64":
	case "linux/arm64":
		p.arch = "arm64"
	default:
		return platform{}, fmt.Errorf("unsupported image platform %q", name)
	}
	return p, nil
}

func (p platform) goCommand(args ...string) *exec.Cmd {
	cmd := exec.Command("go", args...)
	cmd.Stderr = os.Stderr
	cmd.Env = append(os.Environ(),
		"GOWORK=off", "GOENV=off", "GOTOOLCHAIN=local", "GOFLAGS=", "GOEXPERIMENT=",
		"GOOS="+p.os, "GOARCH="+p.arch, "GOAMD64=v1", "CGO_ENABLED="+p.cgo)
	return cmd
}

type goPackage struct {
	ImportPath, Dir, Name string
	Module                *struct {
		Main    bool
		Path    string
		Replace *struct{}
	}
	Incomplete            bool
	Error                 *struct{}
	DepsErrors            []struct{}
	Imports               []string
	GoFiles, CgoFiles     []string
	SFiles, HFiles        []string
	SysoFiles, EmbedFiles []string
	importedData          dataSources
}

func (p platform) packages(module, pattern string) ([]goPackage, error) {
	const fields = "-json=ImportPath,Dir,Name,Module,Incomplete,Error,DepsErrors,Imports,GoFiles,CgoFiles,SFiles,HFiles,SysoFiles,EmbedFiles"
	cmd := p.goCommand("list", "-mod=readonly", "-buildvcs=false", "-pgo=off", "-deps", fields, pattern)
	data, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go list %s: %w", pattern, err)
	}
	root, err := os.Getwd()
	if err != nil {
		return nil, err
	}
	var packages []goPackage
	imports := map[string]dataSources{
		"github.com/pressly/goose/v3":              migration,
		"github.com/riverqueue/river/rivermigrate": migration,
		"github.com/riverqueue/river":              river,
		"github.com/jackc/pgx/v5":                  pgx,
		"github.com/nats-io/nats.go":               nats,
		module + "/internal/platform/outbox/relay": relay,
		module + "/internal/platform/jobs":         executor,
		module + "/internal/platform/inbox":        inbox,
		module + "/internal/platform/outbox":       outbox,
		module + "/internal/platform/idempotency":  idempotency,
	}
	for _, feature := range dataFeatures {
		imports[path.Join(module, feature.dir)] = feature.source
	}
	dec := jsontext.NewDecoder(bytes.NewReader(data))
	for {
		var pkg goPackage
		if err := json.UnmarshalDecode(dec, &pkg); err == io.EOF {
			return packages, nil
		} else if err != nil {
			return nil, fmt.Errorf("go list %s: %w", pattern, err)
		}
		if pkg.Incomplete || pkg.Error != nil || len(pkg.DepsErrors) != 0 || pkg.Name == "" || pkg.ImportPath == "" {
			return nil, fmt.Errorf("go list %s: incomplete package %q", pattern, pkg.ImportPath)
		}
		if pkg.Module == nil {
			continue
		}
		if pkg.Module.Replace != nil {
			return nil, fmt.Errorf("%s: unexpected replacement for %s", pkg.ImportPath, pkg.Module.Path)
		}
		pkg.importedData = imports[pkg.ImportPath]
		for _, dep := range pkg.Imports {
			pkg.importedData |= imports[dep]
		}
		if pkg.importedData != 0 {
			imports[pkg.ImportPath] = pkg.importedData
		}
		if !pkg.Module.Main {
			continue
		}
		dir, err := filepath.Rel(root, pkg.Dir)
		if err != nil || !filepath.IsLocal(dir) || pkg.Module.Path != module || filepath.ToSlash(filepath.Join(module, dir)) != pkg.ImportPath {
			return nil, fmt.Errorf("%s: unexpected package directory %q", pkg.ImportPath, pkg.Dir)
		}
		pkg.Dir = filepath.ToSlash(dir)
		if slices.Contains(strings.Split(pkg.Dir, "/"), "testdata") {
			return nil, fmt.Errorf("%s: runtime package in testdata", pkg.Dir)
		}
		for _, name := range pkg.EmbedFiles {
			if slices.Contains(strings.Split(name, "/"), "testdata") {
				return nil, fmt.Errorf("%s/%s: runtime embed in testdata", pkg.Dir, name)
			}
		}
		packages = append(packages, pkg)
	}
}

func (p platform) check(inv inventory) error {
	expected := make(map[string]*target)
	for _, tool := range inv.Tools {
		expected[tool] = nil
	}
	for i, t := range inv.Targets {
		expected[strings.TrimPrefix(t.Package, "./")] = &inv.Targets[i]
	}
	packages, err := p.packages(inv.module, "./...")
	if err != nil {
		return err
	}
	for _, pkg := range packages {
		if pkg.Name != "main" || len(pkg.GoFiles)+len(pkg.CgoFiles) == 0 {
			continue
		}
		t, ok := expected[pkg.Dir]
		if !ok {
			return fmt.Errorf("%s: unexpected main package", pkg.Dir)
		}
		if t != nil {
			if err := t.checkDataImports(pkg.importedData); err != nil {
				return err
			}
			jobs := pkg.importedData&river != 0
			if p == linux && t.Jobs != jobs {
				return fmt.Errorf("%s: platform-specific River dependency", t.ID)
			}
			t.Jobs = jobs
		}
		delete(expected, pkg.Dir)
	}
	if len(expected) != 0 {
		return fmt.Errorf("missing active main package for %s", strings.Join(slices.Sorted(maps.Keys(expected)), ", "))
	}
	return nil
}
