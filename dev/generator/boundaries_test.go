package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestImportBoundaries(t *testing.T) {
	const root = "unit.test/app"
	for _, test := range []struct {
		from, to string
		blocked  bool
	}{
		{"services/a", "services/ab/client", true},
		{"services/a/internal/svc", "services/a", false},
		{"services/a", "internal/gen/v1", false},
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
	t.Setenv("GOWORK", "off")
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
}
