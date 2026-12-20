package main

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"example.com/backend/dev/internal/profile"
)

func TestRepositoryImportBoundaries(t *testing.T) {
	t.Chdir("../..")
	module, err := profile.NativeGo().Command("list", "-m").Output()
	if err != nil {
		t.Fatal(err)
	}
	if err := checkBoundaries(strings.TrimSpace(string(module))); err != nil {
		t.Fatal(err)
	}
}

func TestImportBoundaries(t *testing.T) {
	const root = "unit.test/app"
	for _, test := range []struct {
		from, to string
		blocked  bool
	}{
		{"services/a", "services/ab/client", true},
		{"services/a/internal/svc", "services/a", false},
		{"services/a/smoke/a", "services/a/internal/logic", true},
		{"services/a/smoke/a", "internal/gen/v1", false},
		{"services/a/smoke/a", "internal/probe", false},
		{"services/a", "internal/gen/v1", false},
		{"services/a", "dev/helper", true},
		{"services/a", "tests", true},
		{"internal/platform", "dev", true},
		{"dev/client", "tests/helper", false},
		{"tests/integration", "services/a", true},
		{"internal/platform", "services/a", true},
		{"internal/platform/web", "internal/gen/v1", true},
		{"internal/platform/web", "internal/shared", false},
		{"internal/gen/v1", "services/a", true},
		{"internal/shared", "internal/platform", true},
		{"internal/shared/id", "internal/gen/v1", true},
		{"internal/shared/id", "services/a", true},
		{"internal/shared", "internal/generator", false},
	} {
		if forbiddenImport(root, root+"/"+test.from, root+"/"+test.to) != test.blocked {
			t.Errorf("%s importing %s: want blocked=%t", test.from, test.to, test.blocked)
		}
	}
	if forbiddenImport(root, root+"/services/a", root+"s/services/b") {
		t.Error("classified a different module as local")
	}
}

func TestCheckBoundariesIncludesTestImports(t *testing.T) {
	const module = "unit.test/app"
	t.Chdir(t.TempDir())
	t.Setenv("GOWORK", filepath.Join(t.TempDir(), "missing.work"))
	t.Setenv("GOENV", filepath.Join(t.TempDir(), "go.env"))
	t.Setenv("GOFLAGS", "-invalid")
	t.Setenv("GOTOOLCHAIN", "invalid")
	t.Setenv("GOEXPERIMENT", "invalid")
	t.Setenv("GOOS", "plan9")
	t.Setenv("GOARCH", "386")
	write := func(name, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", "module "+module+"\n")
	write(os.Getenv("GOENV"), "GOCACHE=relative\n")
	write("services/a/a.go", "package a\n")
	write("services/b/b.go", "package b\n")
	if err := checkBoundaries(module); err != nil {
		t.Fatal(err)
	}
	for _, file := range []struct{ name, pkg string }{
		{"a.go", "a"}, {"a_test.go", "a"}, {"a_test.go", "a_test"},
	} {
		path := "services/a/" + file.name
		write(path, fmt.Sprintf("package %s\nimport _ %q\n", file.pkg, module+"/services/b"))
		err := checkBoundaries(module)
		if err == nil || !strings.Contains(err.Error(), "services/a must not import "+module+"/services/b") {
			t.Errorf("%s in package %s: expected cross-service import error, got %v", path, file.pkg, err)
		}
		write(path, "package "+file.pkg+"\n")
	}
	write("helper/h.go", "package helper\nimport _ \"unit.test/app/services/b\"\n")
	for _, tc := range []struct{ file, source, tag, profile string }{
		{"services/a/dep.go", "a", "", "native"},
		{"services/a/native.go", "a", runtime.GOOS + " && " + runtime.GOARCH, "native"},
		{"internal/platform/web/dep_test.go", "web_test", "foundation", `tags="foundation"`},
		{"internal/shared/dep_linux_amd64.go", "shared", "!cgo", `tags=""`},
		{"internal/gen/dep_test.go", "gen", "linux && !cgo && foundation", `tags="foundation"`},
		{"services/a/smoke/a/dep_test.go", "probe_test", "linux && !cgo && smoke", `tags="smoke"`},
		{"services/b/smoke/b/dep_test.go", "probe_test", "smoke", `tags="smoke"`},
		{"internal/platform/postgres/dep_test.go", "postgres_test", "data", `tags="data"`},
		{"internal/platform/inbox/dep_test.go", "inbox_test", "messaging", `tags="messaging"`},
	} {
		t.Run(tc.file, func(t *testing.T) {
			source := "package " + tc.source + "\nimport _ \"unit.test/app/helper\"\n"
			if tc.tag != "" {
				source = "//go:build " + tc.tag + "\n\n" + source
			}
			write(tc.file, source)
			err := checkBoundaries(module)
			if err == nil || !strings.Contains(err.Error(), tc.profile) ||
				!strings.Contains(err.Error(), " -> unit.test/app/helper -> unit.test/app/services/b") {
				t.Errorf("missing dependency path or build profile: %v", err)
			}
			if err := os.Remove(tc.file); err != nil {
				t.Fatal(err)
			}
		})
	}
	write("helper/h.go", "package helper\n")
	write("helper/h_test.go", "package helper\nimport _ \"unit.test/app/services/b\"\n")
	write("services/a/dep.go", "package a\nimport _ \"unit.test/app/helper\"\n")
	if err := checkBoundaries(module); err != nil {
		t.Fatalf("helper tests are not dependencies of the service: %v", err)
	}
}
