package main

import (
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"example.com/backend/dev/internal/profile"

	"golang.org/x/mod/modfile"
)

type inventory struct {
	Schema  int      `json:"schema"`
	Tools   []string `json:"tools"`
	Targets []target `json:"targets"`
	module  string
}

type target struct {
	ID        string   `json:"id"`
	Package   string   `json:"package"`
	Kind      string   `json:"kind"`
	Peers     []string `json:"peers"`
	Postgres  bool     `json:"postgres,omitzero"`
	Cache     bool     `json:"cache,omitzero"`
	Mode      string   `json:"mode,omitzero"`
	Role      string   `json:"role,omitzero"`
	Once      bool     `json:"once,omitzero"`
	Jobs      bool     `json:"jobs,omitzero"`
	JetStream bool     `json:"jetstream,omitzero"`
	features  []string
	river     bool
}

func (t target) config() string {
	service, command, _ := strings.Cut(t.ID, "/")
	return "services/" + service + "/etc/" + command + ".yaml"
}

var eventPath = regexp.MustCompile(`^api/events/[^/]+/events/v[1-9][0-9]*/[a-z][a-z0-9_]*\.proto$`)

func (inv *inventory) scanSources() ([]string, map[string]bool, error) {
	owners, files := make(map[string]bool), make(map[string]bool)
	var mains []string
	err := filepath.WalkDir(".", func(file string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		file = filepath.ToSlash(file)
		switch file {
		case ".git", ".tools", ".codegraph", "out":
			if entry.IsDir() {
				return filepath.SkipDir
			}
		}
		if !entry.IsDir() && !entry.Type().IsRegular() {
			return fmt.Errorf("%s: symlinks and special files are unsupported", file)
		}
		parts := strings.Split(file, "/")
		service := len(parts) >= 3 && parts[0] == "services"
		command := service && parts[2] == "cmd"
		if !entry.IsDir() {
			files[file] = true
		}
		if entry.Name() == "go.mod" && file != "go.mod" && file != "dev/tools/go.mod" {
			return fmt.Errorf("%s: nested Go module", file)
		}
		if strings.HasPrefix(file, "dev/tools/") && strings.HasSuffix(file, ".go") {
			return fmt.Errorf("%s: the tools module must contain declarations only", file)
		}
		if !command && slices.Contains(parts, "testdata") {
			return nil
		}
		if entry.Name() == ".git" && file != ".git" {
			return fmt.Errorf("%s: nested Git repository", file)
		}
		switch {
		case service && (command || parts[2] == "smoke" || parts[2] == "etc" || parts[2] == "migrations" ||
			parts[2] == "postgres.json" || strings.HasSuffix(file, ".go")):
			owners[parts[1]] = true
		case strings.HasPrefix(file, "api/http/") && strings.HasSuffix(file, ".api"):
			owners[strings.TrimSuffix(strings.TrimPrefix(file, "api/http/"), ".api")] = true
		case strings.HasPrefix(file, "api/proto/") && strings.HasSuffix(file, ".proto"):
			owners[parts[2]] = true
		case strings.HasPrefix(file, "api/events/") && strings.HasSuffix(file, ".proto"):
			if !eventPath.MatchString(file) {
				return fmt.Errorf("invalid event source %q, expected api/events/NAME/events/vN/event_name.proto", file)
			}
			owners[parts[2]] = true
		}
		if command && len(parts) > 5 && strings.HasSuffix(file, ".go") {
			return fmt.Errorf("%s: nested command package", file)
		}
		if entry.IsDir() || !strings.HasSuffix(file, ".go") || strings.HasSuffix(file, "_test.go") {
			return nil
		}
		pkg, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.PackageClauseOnly)
		if err != nil {
			return err
		}
		if pkg.Name.Name == "main" && !(command && len(parts) == 5) {
			mains = append(mains, file)
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	if err := checkIndex(files); err != nil {
		return nil, nil, err
	}
	data, err := os.ReadFile("go.mod")
	if err != nil {
		return nil, nil, err
	}
	for _, file := range mains {
		if !slices.Contains(inv.Tools, path.Dir(file)) {
			return nil, nil, fmt.Errorf("%s: unregistered main package", file)
		}
	}
	mod, err := modfile.Parse("go.mod", data, nil)
	if err != nil {
		return nil, nil, err
	}
	if mod.Module == nil || len(mod.Ignore) != 0 || len(mod.Replace) != 0 {
		return nil, nil, errors.New("go.mod: expected a single module without ignore or replace directives")
	}
	inv.module = mod.Module.Mod.Path
	return slices.Sorted(maps.Keys(owners)), files, nil
}

func discover() (inventory, error) {
	inv := inventory{Schema: 1, Tools: []string{"dev/repo", "dev/migrate"}}
	owners, files, err := inv.scanSources()
	if err != nil {
		return inventory{}, err
	}
	if len(owners) == 0 {
		return inventory{}, errors.New("no deployable commands found in services")
	}
	for _, owner := range owners {
		commands, err := serviceCommands(owner, files)
		if err != nil {
			return inventory{}, err
		}
		inv.Targets = append(inv.Targets, commands...)
	}
	if err := inv.checkData(files); err != nil {
		return inventory{}, err
	}
	for _, p := range []platform{native, linux} {
		if err := p.check(inv); err != nil {
			return inventory{}, fmt.Errorf("%s/%s: %w", p.OS, p.Arch, err)
		}
	}
	return inv, nil
}

func checkIndex(files map[string]bool) error {
	if _, err := os.Lstat(".git"); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	data, err := exec.Command("git", "ls-files", "--stage", "-z").Output()
	if err != nil {
		return fmt.Errorf("git ls-files: %w", err)
	}
	for record := range strings.SplitSeq(string(data), "\x00") {
		if record == "" {
			continue
		}
		header, file, _ := strings.Cut(record, "\t")
		if !strings.HasPrefix(header, "100") || !strings.HasSuffix(header, " 0") {
			return fmt.Errorf("%s: expected a regular tracked file with no merge conflicts", file)
		}
		if !files[file] {
			return fmt.Errorf("%s: tracked file missing or wrong case", file)
		}
	}
	return nil
}

func serviceCommands(owner string, files map[string]bool) ([]target, error) {
	if !profile.ValidService(owner) {
		return nil, fmt.Errorf("invalid service name %q", owner)
	}
	root := "services/" + owner
	http := files["api/http/"+owner+".api"]
	rpc := files["api/proto/"+owner+"/v1/"+owner+".proto"]
	entries, err := os.ReadDir(root + "/cmd")
	if err != nil {
		return nil, err
	}
	var targets []target
	commands := make(map[string]bool)
	for _, entry := range entries {
		name := entry.Name()
		dir := root + "/cmd/" + name
		if !entry.IsDir() || !profile.ValidCommand(name) {
			return nil, fmt.Errorf("%s: invalid command directory", dir)
		}
		t := target{ID: owner + "/" + name, Package: "./" + dir, Peers: []string{}}
		file := profile.WorkerCasePath(owner, name)
		switch {
		case name == owner && (http && rpc || (http || rpc) && files[file]):
			return nil, fmt.Errorf("%s: conflicting worker and serving contracts", dir)
		case files[file]:
			smoke, err := profile.LoadWorkerCase(owner, name)
			if err != nil {
				return nil, err
			}
			t.Kind, t.Mode, t.Role, t.Once, t.features = smoke.Kind, smoke.Mode, smoke.Role, smoke.Once, smoke.Features
		case name != owner:
			return nil, fmt.Errorf("%s: missing %s", dir, file)
		case rpc:
			t.Kind = "rpc"
		default:
			t.Kind = "api"
		}
		if !files[t.config()] {
			return nil, fmt.Errorf("%s: missing command configuration", t.config())
		}
		commands[name] = true
		targets = append(targets, t)
	}
	if !commands[owner] {
		return nil, fmt.Errorf("%s/cmd/%s: missing primary command", root, owner)
	}
	smoke, err := os.ReadDir(root + "/smoke")
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	for _, entry := range smoke {
		if entry.IsDir() && !commands[entry.Name()] {
			return nil, fmt.Errorf("%s/smoke/%s: missing command", root, entry.Name())
		}
	}
	return targets, nil
}
