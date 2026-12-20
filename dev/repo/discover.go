package main

import (
	"encoding/json/v2"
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
	"slices"
	"strings"

	"example.com/backend/dev/internal/profile"

	"golang.org/x/mod/modfile"
)

type inventory struct {
	Schema    int      `json:"schema"`
	Tools     []string `json:"tools"`
	Targets   []target `json:"targets"`
	module    string
	installed dataSources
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
		if !entry.IsDir() && strings.HasPrefix(file, "api/events/") && strings.HasSuffix(file, ".proto") {
			owner, _, err := profile.EventSource(file)
			if err != nil {
				return err
			}
			owners[owner] = true
		}
		if slices.Contains(parts, "testdata") && !command && file != "services/testdata" {
			return nil
		}
		if entry.Name() == ".git" && file != ".git" {
			return fmt.Errorf("%s: nested Git repository", file)
		}
		if entry.Name() == "go.mod" && file != "go.mod" {
			return fmt.Errorf("%s: nested Go module", file)
		}
		if service && (command || strings.EqualFold(parts[2], "service.profile") || parts[2] == "smoke" || parts[2] == "migrations" || strings.HasSuffix(file, ".go")) {
			owners[parts[1]] = true
		}
		if command && len(parts) > 5 && strings.HasSuffix(file, ".go") {
			return fmt.Errorf("%s: nested command package", file)
		}
		if api, ok := strings.CutPrefix(file, "api/http/"); ok && strings.HasSuffix(api, ".api") {
			owners[strings.TrimSuffix(api, ".api")] = true
		}
		if strings.HasPrefix(file, "api/proto/") && strings.HasSuffix(file, ".proto") {
			owners[parts[2]] = true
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
	inv.installed, err = installedData()
	if err != nil {
		return nil, nil, err
	}
	if inv.installed&postgres != 0 {
		inv.Tools = append(inv.Tools, "dev/migrate")
	}
	for _, file := range mains {
		if !slices.Contains(inv.Tools, path.Dir(file)) {
			return nil, nil, fmt.Errorf("%s: unregistered main package", file)
		}
	}
	return slices.Sorted(maps.Keys(owners)), files, nil
}

func discover() (inventory, error) {
	inv := inventory{Schema: 1, Tools: []string{"dev/generator", "dev/repo"}}
	owners, files, err := inv.scanSources()
	if err != nil {
		return inventory{}, err
	}
	data, err := os.ReadFile("go.mod")
	if err != nil {
		return inventory{}, err
	}
	mod, err := modfile.Parse("go.mod", data, nil)
	if err != nil {
		return inventory{}, err
	}
	if mod.Module == nil || len(mod.Ignore) != 0 || len(mod.Replace) != 0 {
		return inventory{}, errors.New("go.mod: expected a single module without ignore or replace directives")
	}
	inv.module = mod.Module.Mod.Path
	if len(owners) == 0 {
		return inventory{}, errors.New("no services found, run just add-service solo api")
	}
	kinds := make(map[string]string)
	for _, owner := range owners {
		if !files["services/"+owner+"/service.profile"] {
			return inventory{}, fmt.Errorf("services/%s/service.profile: missing profile", owner)
		}
		s, _, err := profile.Load(owner)
		if err != nil {
			return inventory{}, fmt.Errorf("services/%s/service.profile: %w", owner, err)
		}
		kinds[owner] = s.Kind
		commands, err := serviceCommands(s, files)
		if err != nil {
			return inventory{}, err
		}
		inv.Targets = append(inv.Targets, commands...)
	}
	if err := inv.checkData(files); err != nil {
		return inventory{}, err
	}
	for _, t := range inv.Targets {
		for _, peer := range t.Peers {
			service, _, _ := strings.Cut(peer, "/")
			if kinds[service] != "rpc" {
				return inventory{}, fmt.Errorf("%s: missing RPC peer %q", t.ID, peer)
			}
		}
	}
	for _, p := range []platform{native, linux} {
		if err := p.check(inv); err != nil {
			return inventory{}, fmt.Errorf("%s/%s: %w", p.os, p.arch, err)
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

func serviceCommands(s profile.Service, files map[string]bool) ([]target, error) {
	root := "services/" + s.Name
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
		t := target{ID: s.Name + "/" + name, Package: "./" + dir, Kind: s.Kind}
		if name == s.Name {
			t.features = s.Features
			if s.Client != "" {
				t.Peers = []string{s.Client + "/" + s.Client}
			}
		} else {
			t.Kind = "worker"
		}
		if t.Kind == "worker" {
			file := root + "/smoke/" + name + "/case.json"
			t.Mode = "ticker"
			if files[file] {
				data, err := os.ReadFile(file)
				if err != nil {
					return nil, err
				}
				var smoke profile.WorkerCase
				if err := json.Unmarshal(data, &smoke, json.RejectUnknownMembers(true)); err != nil {
					return nil, fmt.Errorf("%s: %w", file, err)
				}
				if smoke.Kind != "worker" || name == s.Name && !slices.Equal(s.Features, smoke.Features) {
					return nil, fmt.Errorf("%s: expected worker kind and matching service features", file)
				}
				switch smoke.Mode {
				case "", "ticker":
					if smoke.Role != "" || smoke.Once || len(smoke.Features) != 0 {
						return nil, fmt.Errorf("%s: ticker workers cannot select durable options", file)
					}
				case "durable":
					if smoke.Role != "worker" {
						return nil, fmt.Errorf("%s: durable workers require worker role", file)
					}
					if err := (profile.Service{Name: s.Name, Kind: "worker", Features: smoke.Features}).Validate(); err != nil {
						return nil, fmt.Errorf("%s: %w", file, err)
					}
					t.Mode, t.Role, t.Once, t.features = smoke.Mode, smoke.Role, smoke.Once, smoke.Features
				default:
					return nil, fmt.Errorf("%s: expected ticker or durable mode", file)
				}
			} else if name != s.Name || len(s.Features) > 0 {
				return nil, fmt.Errorf("%s: missing %s", dir, file)
			}
		}
		if !files[t.config()] {
			return nil, fmt.Errorf("%s: missing command configuration", t.config())
		}
		commands[name] = true
		targets = append(targets, t)
	}
	if !commands[s.Name] {
		return nil, fmt.Errorf("%s/cmd/%s: missing primary command", root, s.Name)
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
