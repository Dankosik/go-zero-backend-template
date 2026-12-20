package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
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
	const policy = "dev/policy/exceptions.json"
	const blob = "committed\n\x00\xff\ncontent without final newline"
	tools, err := os.ReadFile("../tools/go.mod")
	if err != nil {
		t.Fatal(err)
	}
	fixture := fstest.MapFS{
		"go.mod":                            {Data: []byte("module source.invalid/base\n\ngo 1.27.5\n")},
		"dev/tools/go.mod":                  {Data: tools},
		"dev/policy/mode":                   {Data: []byte("template\n")},
		"dev/templates/product.md":          {Data: []byte(blob)},
		"dev/templates/product-security.md": {Data: []byte("private reporting")},
		policy:                              {Data: []byte(`[{"owner":"template","id":"EXAMPLE-1"}]`)},
		"dev/templates/product-generator.go.tmpl": {Data: []byte("package main\n")},
		".github/workflows/ci.yml":                {Data: []byte("committed workflow")},
		"internal/platform/peer/client_test.go": {Data: []byte(`package peer_test

import (
	alias "source.invalid/base/internal/platform/local"
	"source.invalid/baseother/internal/platform/web"
)
`)},
		"README.md": {}, "SECURITY.md": {}, "internal/platform/peer/private.key": {},
		"dev/templates/private.key": {}, "other/main.go": {}, "dev/product.sh": {},
		"dev/template_checks.py": {}, "dev/policy/service-tests.json": {}, "dev/policy/contract-tests.txt": {},
		"dev/generator/private.go": {}, "internal/platform/peer/private.go": {},
		"dev/repo/extra.go": {Data: []byte("package main\n")},
	}
	for _, name := range projectAssets {
		if fixture[name] == nil {
			fixture[name] = &fstest.MapFile{}
			if filepath.Ext(name) == ".go" {
				fixture[name].Data = []byte("package fixture\n")
			}
		}
	}
	if err := os.CopyFS(src, fixture); err != nil {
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
	git("replace", "HEAD:dev/templates/product.md", "HEAD:dev/templates/product-security.md")
	if err := os.WriteFile("dev/templates/product.md", []byte("changed"), 0o644); err != nil {
		t.Fatal(err)
	}
	git("add", "dev/templates/product.md")
	if err := os.WriteFile("dev/templates/untracked", []byte("untracked"), 0o644); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(root, "product")
	if err := run([]string{"new-project", "source.invalid/baseother", "../product"}); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"README.md":                 blob,
		"SECURITY.md":               "private reporting",
		"dev/policy/mode":           "product\n",
		policy:                      "[]\n",
		".github/workflows/ci.yml":  "committed workflow",
		"dev/generator/commands.go": "package main\n",
		"go.mod":                    "module source.invalid/baseother\n\ngo 1.27.5\n",
		"internal/platform/peer/client_test.go": `package peer_test

import (
	alias "source.invalid/baseother/internal/platform/local"
	"source.invalid/baseother/internal/platform/web"
)
`,
	} {
		data, err := os.ReadFile(filepath.Join(dst, name))
		if err != nil || string(data) != want {
			t.Errorf("%s = %q, %v, want %q", name, data, err, want)
		}
	}
	var index struct {
		Files map[string]projectEntry `json:"files"`
	}
	data, err := os.ReadFile(filepath.Join(dst, ".foundation-files.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &index); err != nil {
		t.Fatal(err)
	}
	if entry := index.Files[policy]; entry.Owner != "product" || entry.SHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte("[]\n"))) {
		t.Errorf("expected the product's empty exception policy in the index, got %+v", entry)
	}
	for _, name := range []string{
		"dev/templates/untracked", "dev/templates/private.key", "dev/product.sh", "internal/platform/peer/private.key", "other", ".git",
		"dev/generator/private.go", "internal/platform/peer/private.go", "dev/repo/extra.go",
		"dev/template_checks.py", "dev/policy/service-tests.json", "dev/policy/contract-tests.txt",
		"dev/templates/product.md", "dev/templates/product-security.md", "dev/templates/product-generator.go.tmpl",
	} {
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
	t.Run("dirty component selection", func(t *testing.T) {
		const path = "dev/internal/profile/assets.go"
		if err := os.WriteFile(path, []byte("package fixture\nconst GeneratorVersion = \"changed\"\n"), 0644); err != nil {
			t.Fatal(err)
		}
		for _, stage := range []bool{false, true} {
			if stage {
				git("add", path)
			}
			if err := newProject("source.invalid/baseother", "../drift"); err == nil || !strings.Contains(err.Error(), "component selection") {
				t.Fatalf("dirty selector published or failed for another reason: %v", err)
			}
			if _, err := os.Lstat("../drift"); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("selector drift left a product")
			}
		}
		git("checkout", "HEAD", "--", path)
	})
	t.Run("failed staging", func(t *testing.T) {
		t.Setenv("GOPROXY", "off")
		const path = "internal/platform/peer/client_test.go"
		if err := os.WriteFile(path, []byte("package peer_test\nimport _ \"unavailable.invalid/staging\"\n"), 0644); err != nil {
			t.Fatal(err)
		}
		git("commit", "-qm", "unresolvable import", "--", path)
		err := newProject("source.invalid/baseother", "../failed")
		if err == nil || !strings.Contains(err.Error(), "go mod tidy in product") {
			t.Fatalf("expected a staging error, got %v", err)
		}
		if entries, err := os.ReadDir(root); err != nil || len(entries) != 2 {
			t.Fatal("failed staging left files or published a partial product")
		}
		git("checkout", "HEAD^", "--", path)
		git("commit", "-qm", "restore fixture", "--", path)
	})
	for _, flag := range []string{"--postgres", "--cache", "--idempotency", "--jobs", "--jetstream", "--outbox", "--inbox"} {
		if err := newProject("source.invalid/baseother", "../failed", flag); err == nil || !strings.Contains(err.Error(), "missing committed template file") {
			t.Fatalf("missing component asset accepted: %v", err)
		}
	}
	for _, module := range []string{"bad path", "source.invalid/base"} {
		if err := newProject(module, "../second"); err == nil {
			t.Errorf("accepted product module %q", module)
		}
	}
	t.Run("committedToolReplacement", func(t *testing.T) {
		const manifest = "dev/tools/go.mod"
		if err := os.WriteFile(manifest, append(tools, "\nreplace golang.org/x/net => ../local\n"...), 0o644); err != nil {
			t.Fatal(err)
		}
		git("add", manifest)
		git("commit", "-qm", "local tool dependency")
		if err := os.WriteFile(manifest, tools, 0o644); err != nil {
			t.Fatal(err)
		}
		git("add", manifest)
		if err := newProject("product.invalid/app", "../second"); err == nil || !strings.Contains(err.Error(), manifest) {
			t.Fatalf("committed tool replacement error = %v", err)
		}
		if _, err := os.Lstat("../second"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unexpected product after invalid tool graph: %v", err)
		}
	})
	if err := os.Symlink("../main.go", "dev/templates/link"); err != nil {
		t.Fatal(err)
	}
	git("add", "dev/templates/link")
	git("commit", "-qm", "link")
	if err := newProject("product.invalid/app", "../second"); err == nil || !strings.Contains(err.Error(), "dev/templates/link") {
		t.Fatalf("committed symlink error = %v", err)
	}
	git("rm", "-q", "dev/templates/link")
	const entry = "dev/templates/product-generator.go.tmpl"
	git("rm", "-q", entry)
	git("commit", "-qm", "missing service commands")
	if err := newProject("product.invalid/app", "../second"); err == nil || !strings.Contains(err.Error(), entry) {
		t.Fatalf("missing generator entry error = %v", err)
	}
	git("checkout", "HEAD^", "--", entry)
	const workflow = ".github/workflows/ci.yml"
	git("rm", "-q", workflow)
	git("commit", "-qm", "missing workflow")
	if err := newProject("product.invalid/app", "../second"); err == nil || !strings.Contains(err.Error(), workflow) {
		t.Fatalf("missing workflow error = %v", err)
	}
	if err := os.Symlink("../../README.md", workflow); err != nil {
		t.Fatal(err)
	}
	git("add", workflow)
	git("commit", "-qm", "link")
	if err := newProject("product.invalid/app", "../second"); err == nil || !strings.Contains(err.Error(), workflow) {
		t.Fatalf("committed symlink error = %v", err)
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 2 {
		t.Fatalf("unexpected files after failed creation: %v, %v", entries, err)
	}
}

func TestProjectOptionDiagnostics(t *testing.T) {
	const options = ", expected --postgres, --cache, --idempotency, --jobs, --jetstream, --outbox, --inbox"
	for _, tc := range []struct {
		options []string
		want    string
	}{
		{[]string{"cache"}, "unknown project option at position 1" + options},
		{[]string{"--unknown"}, "unknown project option at position 1" + options},
		{[]string{"--cache", "--private=value"}, "unknown project option at position 2" + options},
		{[]string{"--postgres", "--cache", "--unknown"}, "unknown project option at position 3" + options},
		{[]string{"--cache", "--cache", "--unknown"}, "expected at most one --cache option"},
		{[]string{"--postgres", "--postgres"}, "expected at most one --postgres option"},
	} {
		dst := filepath.Join(t.TempDir(), "product")
		args := append([]string{"new-project", "example.org/library", dst}, tc.options...)
		if err := run(args); err == nil || err.Error() != tc.want {
			t.Errorf("expected %q without echoing unknown input", tc.want)
		}
		if _, err := os.Lstat(dst); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("invalid options left a product")
		}
	}
}

func TestProjectRejectsRecursiveExportAndLocalReplacement(t *testing.T) {
	for _, test := range []struct{ mode, replace, reason string }{
		{"product", "", "template policy"},
		{"template", "replace x.invalid/a => ../a\n", "local replacement"},
		{"template", "replace x.invalid/a => x.invalid/b v1.2.3\n", "versioned replacements"},
		{"template", "ignore ./services\n", "ignore directives"},
	} {
		files := map[string][]byte{
			"dev/policy/mode": []byte(test.mode),
			"go.mod":          []byte("module source.invalid/base\n" + test.replace),
		}
		err := configureProject(files, "test", "product.invalid/app")
		if err == nil || !strings.Contains(err.Error(), test.reason) {
			t.Errorf("expected %q, got %v", test.reason, err)
		}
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
