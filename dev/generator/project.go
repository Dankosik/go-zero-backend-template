package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/format"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/mod/modfile"
	"golang.org/x/mod/module"
)

func newProject(modulePath, destination string) error {
	if err := module.CheckPath(modulePath); err != nil {
		return err
	}
	target, err := projectDestination(destination)
	if err != nil {
		return err
	}
	head, err := projectGit("rev-parse", "--show-prefix", "--verify", "HEAD^{commit}")
	if err != nil {
		return err
	}
	prefix, commit, ok := strings.Cut(string(head), "\n")
	if !ok || prefix != "" {
		return errors.New("run new-project from the template repository root")
	}
	commit = strings.TrimSpace(commit)
	files, err := projectFiles(commit)
	if err != nil {
		return err
	}
	if err := configureProject(files, commit, modulePath); err != nil {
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

func projectGit(args ...string) ([]byte, error) {
	out, err := exec.Command("git", append([]string{"--no-replace-objects"}, args...)...).Output()
	if err != nil {
		return nil, fmt.Errorf("reading committed template with git %s: %w", args[0], err)
	}
	return out, nil
}

func projectFiles(commit string) (map[string][]byte, error) {
	required := []string{"LICENSE", "go.mod", "go.sum", ".gitignore", "mise.toml", "justfile", "buf.yaml", "dev/templates/product.md"}
	packages := map[string]bool{
		"dev/generator":           false,
		"internal/platform/local": false,
		"internal/platform/web":   false,
		"internal/platform/peer":  false,
	}
	tree, err := projectGit("ls-tree", "-rz", "--full-tree", commit)
	if err != nil {
		return nil, err
	}
	files := make(map[string][]byte)
	for line := range strings.SplitSeq(string(tree), "\x00") {
		header, name, _ := strings.Cut(line, "\t")
		dir := path.Dir(name)
		_, isPackage := packages[dir]
		if isPackage && path.Ext(name) == ".go" {
			if !strings.HasSuffix(name, "_test.go") {
				packages[dir] = true
			}
		} else if !slices.Contains(required, name) && !strings.HasPrefix(name, "dev/templates/") {
			continue
		}
		object, regular := strings.CutPrefix(header, "100644 blob ")
		if !regular {
			return nil, fmt.Errorf("expected regular template file %q", name)
		}
		files[name], err = projectGit("cat-file", "blob", object)
		if err != nil {
			return nil, err
		}
	}
	for _, name := range required {
		if _, ok := files[name]; !ok {
			return nil, fmt.Errorf("missing committed template file %q", name)
		}
	}
	for dir, found := range packages {
		if !found {
			return nil, fmt.Errorf("missing committed template package %q", dir)
		}
	}
	return files, nil
}

func configureProject(files map[string][]byte, commit, modulePath string) error {
	mod, err := modfile.Parse("go.mod", files["go.mod"], nil)
	if err != nil {
		return err
	}
	if mod.Module == nil || module.CheckPath(mod.Module.Mod.Path) != nil {
		return errors.New("invalid template module")
	}
	source := mod.Module.Mod.Path
	if modulePath == source {
		return errors.New("product module must differ from the template module")
	}
	for _, replacement := range mod.Replace {
		if replacement.New.Version == "" {
			return errors.New("template module has a local replacement")
		}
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
	manifest, err := json.MarshalIndent(map[string]string{
		"source_commit":     commit,
		"module":            modulePath,
		"generator_version": "1",
	}, "", "  ")
	if err != nil {
		return err
	}
	files[".foundation.json"] = append(manifest, '\n')
	files["README.md"] = files["dev/templates/product.md"]
	return nil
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
