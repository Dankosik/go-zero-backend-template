package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/format"
	"go/parser"
	"go/token"
	"io"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"example.com/backend/dev/internal/profile"

	"golang.org/x/mod/modfile"
	"golang.org/x/mod/module"
)

func run(args []string) error {
	const usage = "new-project MODULE DEST [--postgres] [--cache] [--idempotency] [--jobs] [--jetstream] [--outbox] [--inbox]"
	if len(args) > 0 && args[0] == "new-project" {
		if len(args) < 3 {
			return errors.New("use " + usage)
		}
		return newProject(args[1], args[2], args[3:]...)
	}
	return runServices(args, usage+", ")
}

func newProject(modulePath, destination string, options ...string) error {
	var keys []string
	for i, option := range options {
		key, ok := strings.CutPrefix(option, "--")
		if !ok || profile.DataAssets(key) == nil {
			return fmt.Errorf("unknown project option at position %d, expected --%s", i+1, strings.Join(profile.Components, ", --"))
		}
		if slices.Contains(keys, key) {
			return fmt.Errorf("expected at most one %s option", option)
		}
		keys = append(keys, key)
	}
	keys = profile.Resolve(keys)
	if err := module.CheckPath(modulePath); err != nil {
		return err
	}
	target, err := projectDestination(destination)
	if err != nil {
		return err
	}
	head, err := projectGit(nil, "rev-parse", "--show-prefix", "--verify", "HEAD^{commit}")
	if err != nil {
		return err
	}
	prefix, commit, ok := strings.Cut(string(head), "\n")
	if !ok || prefix != "" {
		return errors.New("run new-project from the template repository root")
	}
	commit = strings.TrimSpace(commit)
	if _, err := projectGit(nil, "diff", "--quiet", "--no-ext-diff", commit, "--", "dev/generator/project.go", "dev/internal/profile/assets.go"); err != nil {
		return errors.New("commit the project exporter and component selection before exporting")
	}
	files, err := projectFiles(commit, keys)
	if err != nil {
		return err
	}
	if err := configureProject(files, commit, modulePath, keys...); err != nil {
		return err
	}
	var p plan
	for _, name := range slices.Sorted(maps.Keys(files)) {
		if err := p.add(name, files[name], ""); err != nil {
			return err
		}
	}
	stage, err := os.MkdirTemp(filepath.Dir(target), ".foundation-*")
	if err != nil {
		return err
	}
	if err = p.apply(stage, false); err == nil {
		err = finishProject(stage, files)
	}
	if err == nil {
		err = os.Rename(stage, target)
	}
	if err != nil {
		return errors.Join(err, os.RemoveAll(stage))
	}
	return nil
}

func projectDestination(destination string) (string, error) {
	const separator = string(filepath.Separator)
	parent, leaf := filepath.Split(strings.TrimRight(destination, separator))
	if !filepath.IsLocal(leaf) || leaf == "." {
		return "", fmt.Errorf("invalid project destination %q", destination)
	}
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		return "", err
	}
	if filepath.IsAbs(parent) {
		volume := filepath.VolumeName(parent)
		dir, parent = volume+separator, parent[len(volume):]
	}
	for part := range strings.SplitSeq(parent, separator) {
		dir = filepath.Join(dir, part)
		if runtime.GOOS == "darwin" && (dir == "/tmp" || dir == "/var" || dir == "/etc") {
			dir, err = filepath.EvalSymlinks(dir)
			if err != nil {
				return "", err
			}
		}
		info, err := os.Lstat(dir)
		if err != nil {
			return "", err
		}
		if !info.IsDir() {
			return "", fmt.Errorf("expected a directory without symlinks at %q", dir)
		}
	}
	root, err := os.Stat(".")
	if err != nil {
		return "", err
	}
	for ancestor := dir; ; ancestor = filepath.Dir(ancestor) {
		info, err := os.Stat(ancestor)
		if err != nil {
			return "", err
		}
		if os.SameFile(info, root) {
			return "", errors.New("project destination must be outside the template repository")
		}
		if ancestor == filepath.Dir(ancestor) {
			break
		}
	}
	target := filepath.Join(dir, leaf)
	if _, err := os.Lstat(target); err == nil {
		return "", fmt.Errorf("project destination %q already exists", target)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return target, nil
}

func projectGit(input io.Reader, args ...string) ([]byte, error) {
	cmd := exec.Command("git", append([]string{"--no-replace-objects"}, args...)...)
	cmd.Stdin = input
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("reading committed template with git %s: %w", args[0], err)
	}
	return out, nil
}

var projectAssets = []string{
	"LICENSE", "go.mod", "go.sum", "mise.toml", "mise.lock", "justfile", "buf.yaml",
	".gitignore", ".dockerignore", ".golangci.yml", ".github/renovate.json",
	".github/workflows/ci.yml", ".github/workflows/candidate.yml",
	"build/Dockerfile", "build/docker-bake.hcl", "build/images.lock.json", "build/evidence.schema.json", "build/README.md",
	"deploy/compose.yaml", "deploy/README.md", "docs/operations/release.md",
	"dev/ci.sh", "dev/images.sh", "dev/smoke.sh", "dev/tools.sh",
	"dev/verify.py", "dev/pr_gate.py", "dev/evidence.py", "dev/security.py", "dev/contracts.py",
	"dev/generator/workers.go",
	"dev/generator/main.go", "dev/generator/tools.go", "dev/generator/render.go", "dev/generator/boundaries.go", "dev/generator/publish.go",
	"dev/generator/boundaries_test.go", "dev/generator/publish_test.go",
	"dev/repo/main.go", "dev/repo/build.go", "dev/repo/context.go", "dev/repo/discover.go", "dev/repo/packages.go", "dev/repo/data.go", "dev/repo/cli_test.go",
	"dev/internal/profile/profile.go", "dev/internal/profile/assets.go",
	"internal/probe/http.go", "internal/probe/listener.go", "internal/probe/rpc.go", "internal/probe/stores.go", "internal/probe/request.go",
	"internal/platform/local/config.go", "internal/platform/local/config_test.go",
	"internal/platform/web/json.go", "internal/platform/web/json_test.go", "internal/platform/web/server.go", "internal/platform/web/server_test.go",
	"internal/platform/peer/client.go", "internal/platform/peer/client_test.go", "internal/platform/peer/server.go", "internal/platform/peer/server_test.go",
	"dev/internal/probe/plan_test.go", "dev/internal/probe/compose_test.go", "dev/internal/probe/runtime_test.go", "dev/internal/probe/data_test.go",
	"dev/internal/probe/jetstream_test.go", "dev/internal/probe/owner_test.go", "internal/platform/testkit/mtls/cert.go",
	"dev/policy/mode", "dev/policy/exceptions.json", toolManifest, "dev/tools/go.sum",
	"dev/templates/api-double.go.tmpl", "dev/templates/api-operation_test.go.tmpl", "dev/templates/rpc-double.go.tmpl",
	"dev/templates/api-smoke.go.tmpl", "dev/templates/rpc-smoke.go.tmpl", "dev/templates/worker-smoke.go.tmpl",
	"dev/templates/buf.gen.yaml.tmpl", "dev/templates/config.go.tmpl", "dev/templates/context.go.tmpl",
	"dev/templates/buf.events.yaml.tmpl",
	"dev/templates/main.go.tmpl", "dev/templates/worker.go.tmpl", "dev/templates/worker.yaml.tmpl",
	"dev/templates/service.api.tmpl", "dev/templates/service.proto.tmpl", "dev/templates/service.yaml.tmpl",
	"dev/templates/goctl/api/handler.tpl", "dev/templates/goctl/api/logic.tpl",
	"dev/templates/goctl/rpc/logic.tpl", "dev/templates/goctl/rpc/logic-func.tpl",
}

func projectFiles(commit string, keys []string) (map[string][]byte, error) {
	assets := map[string]string{
		"dev/templates/product.md":                "README.md",
		"dev/templates/product-security.md":       "SECURITY.md",
		"dev/templates/product-generator.go.tmpl": "dev/generator/commands.go",
	}
	for _, name := range projectAssets {
		assets[name] = name
	}
	for _, key := range keys {
		for _, name := range profile.DataAssets(key) {
			assets[name] = name
		}
	}
	tree, err := projectGit(nil, "ls-tree", "-rz", "--full-tree", commit)
	if err != nil {
		return nil, err
	}
	type blob struct{ target, oid string }
	files := make(map[string][]byte, len(assets))
	var blobs []blob
	var input bytes.Buffer
	for line := range strings.SplitSeq(string(tree), "\x00") {
		header, name, _ := strings.Cut(line, "\t")
		target, selected := assets[name]
		object, regular := strings.CutPrefix(header, "100644 blob ")
		if !regular && (selected || strings.HasPrefix(name, "dev/templates/")) {
			return nil, fmt.Errorf("expected regular template file %q", name)
		}
		if !selected {
			continue
		}
		if _, exists := files[target]; exists {
			return nil, fmt.Errorf("duplicate product file %q", target)
		}
		files[target] = nil
		blobs = append(blobs, blob{target, object})
		input.WriteString(object)
		input.WriteByte('\n')
	}
	for name, target := range assets {
		if _, ok := files[target]; !ok {
			return nil, fmt.Errorf("missing committed template file %q", name)
		}
	}
	batch, err := projectGit(&input, "cat-file", "--batch")
	if err != nil {
		return nil, err
	}
	for _, blob := range blobs {
		header, body, ok := bytes.Cut(batch, []byte{'\n'})
		rawSize, matches := strings.CutPrefix(string(header), blob.oid+" blob ")
		size, err := strconv.Atoi(rawSize)
		if !ok || !matches || err != nil || size < 0 || size >= len(body) || body[size] != '\n' {
			return nil, fmt.Errorf("invalid git blob for %q", blob.target)
		}
		files[blob.target] = body[:size:size]
		batch = body[size+1:]
	}
	if len(batch) != 0 {
		return nil, errors.New("unexpected trailing data from git cat-file")
	}
	return files, nil
}

func projectModule(data []byte) (*modfile.File, error) {
	mod, err := modfile.Parse("go.mod", data, nil)
	if err != nil {
		return nil, err
	}
	if mod.Module == nil || module.CheckPath(mod.Module.Mod.Path) != nil {
		return nil, errors.New("go.mod: invalid module path")
	}
	if len(mod.Replace) != 0 || len(mod.Ignore) != 0 {
		return nil, errors.New("go.mod: local replacements, versioned replacements and ignore directives are unsupported")
	}
	return mod, nil
}

func configureProject(files map[string][]byte, commit, modulePath string, keys ...string) error {
	for _, name := range []string{".foundation.json", ".foundation-files.json"} {
		if _, exists := files[name]; exists {
			return fmt.Errorf("conflicting product output %q", name)
		}
	}
	if strings.TrimSpace(string(files["dev/policy/mode"])) != "template" {
		return errors.New("new-project requires the template policy")
	}
	files["dev/policy/mode"] = []byte("product\n")
	files["dev/policy/exceptions.json"] = []byte("[]\n")
	mod, err := projectModule(files["go.mod"])
	if err != nil {
		return err
	}
	source := mod.Module.Mod.Path
	if modulePath == source {
		return errors.New("product module must differ from the template module")
	}
	if _, err := parseToolModule(files[toolManifest]); err != nil {
		return err
	}
	if err := mod.AddModuleStmt(modulePath); err != nil {
		return err
	}
	files["go.mod"], err = mod.Format()
	if err != nil {
		return err
	}
	for name, data := range files {
		if path.Ext(name) == ".go" && !strings.HasPrefix(name, "dev/templates/") {
			files[name], err = projectImports(name, data, source, modulePath)
			if err != nil {
				return err
			}
		}
	}
	provenance := map[string]string{
		"source_commit":     commit,
		"module":            modulePath,
		"generator_version": profile.GeneratorVersion,
	}
	for _, key := range keys {
		provenance[key] = "true"
	}
	manifest, err := json.MarshalIndent(provenance, "", "  ")
	if err != nil {
		return err
	}
	files[".foundation.json"] = append(manifest, '\n')
	return nil
}

func finishProject(stage string, files map[string][]byte) error {
	cmd := exec.Command("go", "mod", "tidy")
	cmd.Dir = stage
	cmd.Stderr = os.Stderr
	profile.ConfigureGo(cmd)
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("go mod tidy in product: %w", err)
	}
	index := struct {
		Version int                     `json:"version"`
		Profile string                  `json:"profile"`
		Files   map[string]projectEntry `json:"files"`
	}{1, "product", make(map[string]projectEntry, len(files))}
	for name := range files {
		data, err := os.ReadFile(filepath.Join(stage, name))
		if err != nil {
			return err
		}
		if name == "go.mod" {
			mod, err := projectModule(data)
			if err != nil {
				return err
			}
			if _, err := profile.ParseProvenance(files[".foundation.json"], mod.Module.Mod.Path); err != nil {
				return err
			}
		}
		owner := "shared"
		switch {
		case name == ".foundation.json":
			owner = "provenance"
		case name == "go.mod", name == "go.sum", name == "README.md", name == "SECURITY.md",
			strings.HasPrefix(name, ".github/"), strings.HasPrefix(name, "dev/policy/"):
			owner = "product"
		}
		index.Files[name] = projectEntry{Mode: "100644", Owner: owner, SHA256: digest(data)}
	}
	inventory, err := json.MarshalIndent(index, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(stage, ".foundation-files.json"), append(inventory, '\n'), 0o644)
}

type projectEntry struct {
	Mode   string `json:"mode"`
	Owner  string `json:"owner"`
	SHA256 string `json:"sha256"`
}

func projectImports(name string, data []byte, source, target string) ([]byte, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, name, data, parser.ParseComments|parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	changed := false
	for _, spec := range file.Imports {
		p, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return nil, err
		}
		if p == source || strings.HasPrefix(p, source+"/") {
			spec.Path.Value = strconv.Quote(target + p[len(source):])
			changed = true
		}
	}
	if !changed {
		return data, nil
	}
	var buf bytes.Buffer
	if err := format.Node(&buf, fset, file); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
