package adoptiontest

import (
	"debug/buildinfo"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"golang.org/x/mod/modfile"
)

type Paths []string

func (paths Paths) Has(name string) bool {
	return slices.ContainsFunc(paths, func(path string) bool {
		return path == name || strings.HasSuffix(name, "/") && strings.HasPrefix(path, name)
	})
}

func (paths Paths) Reject(t *testing.T, forbidden ...string) {
	t.Helper()
	for _, name := range forbidden {
		if paths.Has(name) {
			t.Fatalf("unexpected dependency %q", name)
		}
	}
}

func Product(t *testing.T, dir string, forbidden ...string) *modfile.File {
	t.Helper()
	name := filepath.Join(dir, "go.mod")
	data, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	f, err := modfile.Parse(name, data, nil)
	if err != nil {
		t.Fatal(err)
	}
	if f.Module == nil || len(f.Replace) != 0 {
		t.Fatalf("%s must declare an independent module without replacements", name)
	}
	paths := Paths{f.Module.Mod.Path}
	for _, req := range f.Require {
		paths = append(paths, req.Mod.Path)
	}
	paths.Reject(t, "example.com/backend", "example.com/backend/")
	paths.Reject(t, forbidden...)
	return f
}

func Binary(t *testing.T, name string) Paths {
	t.Helper()
	info, err := buildinfo.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	if info.Main.Path == "" || info.Main.Replace != nil {
		t.Fatalf("%s lacks an independent main module", name)
	}
	paths := Paths{info.Main.Path}
	for _, dep := range info.Deps {
		if dep.Replace != nil {
			t.Fatalf("%s replaces %s with %s", name, dep.Path, dep.Replace.Path)
		}
		paths = append(paths, dep.Path)
	}
	paths.Reject(t, "example.com/backend", "example.com/backend/")
	return paths
}
