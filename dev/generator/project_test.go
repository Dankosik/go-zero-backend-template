package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
)

func TestProjectUsesOnlyCommittedProductFiles(t *testing.T) {
	root := t.TempDir()
	src := filepath.Join(root, "source")
	if err := os.CopyFS(src, fstest.MapFS{
		"go.mod": {Data: []byte("module source.invalid/base\n")},
		"go.sum": {}, "LICENSE": {}, ".gitignore": {}, "mise.toml": {}, "justfile": {}, "buf.yaml": {},
		"dev/templates/product.md":          {Data: []byte("committed")},
		"dev/generator/main.go":             {Data: []byte("package main\n")},
		"internal/platform/local/config.go": {Data: []byte("package local\n")},
		"internal/platform/web/http.go":     {Data: []byte("package web\n")},
		"internal/platform/peer/rpc.go":     {Data: []byte("package peer\n")},
		"internal/platform/peer/rpc_test.go": {Data: []byte(`package peer_test

import (
	alias "source.invalid/base/internal/platform/local"
	"source.invalid/baseother"
)
`)},
		"README.md": {}, "internal/platform/peer/private.key": {}, "other/main.go": {},
	}); err != nil {
		t.Fatal(err)
	}
	t.Chdir(src)
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull}
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, output)
		}
	}
	git("init", "-q")
	git("config", "user.name", "Test")
	git("config", "user.email", "test@invalid")
	git("add", "--all")
	git("commit", "-qm", "source")
	if err := os.WriteFile("dev/templates/product.md", []byte("changed"), 0o644); err != nil {
		t.Fatal(err)
	}
	git("add", "dev/templates/product.md")
	if err := os.WriteFile("dev/templates/untracked", []byte("untracked"), 0o644); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(root, "product")
	if err := newProject("product.invalid/app", "../product"); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"README.md":                "committed",
		"dev/templates/product.md": "committed",
		"go.mod":                   "module product.invalid/app\n",
		"internal/platform/peer/rpc_test.go": `package peer_test

import (
	alias "product.invalid/app/internal/platform/local"
	"source.invalid/baseother"
)
`,
	} {
		data, err := os.ReadFile(filepath.Join(dst, name))
		if err != nil || string(data) != want {
			t.Errorf("%s = %q, %v, want %q", name, data, err, want)
		}
	}
	for _, name := range []string{"dev/templates/untracked", "internal/platform/peer/private.key", "other", ".git"} {
		if _, err := os.Lstat(filepath.Join(dst, name)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("unexpected product path %q, stat error %v", name, err)
		}
	}
	t.Run("from a subdirectory", func(t *testing.T) {
		t.Chdir("dev")
		if err := newProject("product.invalid/app", "../accidental"); err == nil {
			t.Error("created a product inside the source checkout")
		}
	})
	for _, module := range []string{"bad path", "source.invalid/base"} {
		if err := newProject(module, "../second"); err == nil {
			t.Errorf("accepted product module %q", module)
		}
	}
	if err := os.Symlink("../main.go", "dev/templates/link"); err != nil {
		t.Fatal(err)
	}
	git("add", "dev/templates/link")
	git("commit", "-qm", "link")
	if err := newProject("product.invalid/app", "../second"); err == nil || !strings.Contains(err.Error(), "dev/templates/link") {
		t.Fatalf("committed symlink error = %v", err)
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 2 {
		t.Fatalf("unexpected files after failed creation: %v, %v", entries, err)
	}
}

func TestProjectDestinationRequiresUnusedPathOutsideSource(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"source/child", "empty"} {
		if err := os.MkdirAll(filepath.Join(root, name), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "file"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for link, target := range map[string]string{"dangling": "missing", "alias": "empty"} {
		if err := os.Symlink(target, filepath.Join(root, link)); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(filepath.Join(root, "source"))
	for _, name := range []string{
		"", ".", "..", "new", "child/new", "../source/child/new",
		"../empty", "../file", "../missing/new", "../dangling",
		"../alias/new", "../alias/../new", filepath.Join(root, "alias", "new"),
	} {
		if target, err := projectDestination(name); err == nil {
			t.Errorf("accepted %q as %q", name, target)
		}
	}
	want, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"../new", filepath.Join(root, "new")} {
		if target, err := projectDestination(name); err != nil || target != filepath.Join(want, "new") {
			t.Errorf("destination %q = %q, %v", name, target, err)
		}
	}
}
