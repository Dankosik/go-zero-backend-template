package main

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"reflect"
	"slices"
	"strings"
)

func (inv inventory) imageTargets(args []string) ([]target, error) {
	if len(args) == 0 {
		return inv.Targets, nil
	}
	if len(args) == 1 {
		if args[0] == "" {
			if len(inv.Targets) != 1 {
				return nil, errors.New("select a service or service/command")
			}
			return inv.Targets, nil
		}
		app, err := inv.selectTarget(args[0])
		if err != nil {
			return nil, err
		}
		ids := map[string]bool{}
		add := func(t target) {
			ids[t.ID] = true
			for _, peer := range t.Peers {
				ids[peer] = true
			}
		}
		if app.Postgres && os.Getenv("SMOKE_ACTION") == "smoke" {
			owner, _, _ := strings.Cut(app.ID, "/")
			for _, t := range inv.Targets {
				if t.ID == app.ID || t.Postgres && strings.HasPrefix(t.ID, owner+"/") {
					add(t)
				}
			}
		} else {
			add(app)
		}
		var group []target
		for _, t := range inv.Targets {
			if ids[t.ID] {
				group = append(group, t)
			}
		}
		return group, nil
	}
	data, err := os.ReadFile(args[1])
	if err != nil {
		return nil, err
	}
	var plan inventory
	if err := json.Unmarshal(data, &plan, json.RejectUnknownMembers(true)); err != nil {
		return nil, fmt.Errorf("%s: %w", args[1], err)
	}
	ids := make(map[string]bool)
	for _, t := range plan.Targets {
		if ids[t.ID] {
			return nil, fmt.Errorf("%s: duplicate image target %q", args[1], t.ID)
		}
		ids[t.ID] = true
	}
	var selected []target
	for _, t := range inv.Targets {
		if args[0] == "--focus" && !ids[t.ID] {
			continue
		}
		for _, peer := range t.Peers {
			if !ids[peer] {
				return nil, fmt.Errorf("%s: %s missing peer %q", args[1], t.ID, peer)
			}
		}
		selected = append(selected, t)
	}
	if plan.Schema != inv.Schema || !slices.Equal(plan.Tools, inv.Tools) || len(selected) == 0 || !slices.EqualFunc(plan.Targets, selected, matchesPlan) {
		return nil, fmt.Errorf("%s: image plan differs from current inventory", args[1])
	}
	return selected, nil
}

func matchesPlan(planned, actual target) bool {
	actual.features = nil
	actual.river = false
	return reflect.DeepEqual(planned, actual)
}

func (p platform) imageContexts(inv inventory, dest string) (err error) {
	if err := os.Mkdir(dest, 0700); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, os.RemoveAll(dest))
		}
	}()
	for _, t := range inv.Targets {
		dir := path.Join(dest, t.ID)
		if err := os.MkdirAll(path.Dir(dir), 0700); err != nil {
			return err
		}
		if err := p.imageContext(inv.module, t, dir); err != nil {
			return fmt.Errorf("%s: %w", t.ID, err)
		}
	}
	plan, err := json.Marshal(inv)
	if err != nil {
		return err
	}
	if err := os.WriteFile(path.Join(dest, "plan.json"), plan, 0600); err != nil {
		return err
	}
	return printTargetIDs(inv.Targets)
}

func (p platform) imageContext(module string, t target, dest string) error {
	packages, err := p.packages(module, t.Package)
	if err != nil {
		return err
	}
	service, _, _ := strings.Cut(t.ID, "/")
	files := []string{"go.mod", "go.sum"}
	found := false
	for _, pkg := range packages {
		local, owned := strings.CutPrefix(pkg.Dir, "services/"+service+"/")
		if !strings.HasPrefix(pkg.Dir, "internal/") && !owned {
			return fmt.Errorf("%s: package outside the build context of %s", pkg.Dir, t.ID)
		}
		switch dir, _, _ := strings.Cut(local, "/"); dir {
		case "etc", "smoke":
			return fmt.Errorf("%s: excluded package", pkg.Dir)
		}
		if "./"+pkg.Dir == t.Package && pkg.Name == "main" {
			if err := t.checkDataImports(pkg.importedData); err != nil {
				return err
			}
			found = true
		}
		if len(pkg.SysoFiles) != 0 || len(pkg.CgoFiles) != 0 {
			return fmt.Errorf("%s: unsupported native objects or cgo", pkg.Dir)
		}
		for _, name := range slices.Concat(pkg.GoFiles, pkg.SFiles, pkg.HFiles, pkg.EmbedFiles) {
			file := pkg.Dir + "/" + name
			if !runtimeInput(file) {
				return fmt.Errorf("%s: excluded build input", file)
			}
			files = append(files, file)
		}
	}
	if !found {
		return fmt.Errorf("%s: missing build inputs", t.ID)
	}
	if err := os.Mkdir(dest, 0700); err != nil {
		return err
	}
	if err := copyContext(files, dest); err != nil {
		return errors.Join(err, os.RemoveAll(dest))
	}
	return nil
}

func runtimeInput(file string) bool {
	if !fs.ValidPath(file) || strings.ContainsAny(file, "\\\r\n") || strings.HasSuffix(file, "_test.go") {
		return false
	}
	for part := range strings.SplitSeq(strings.ToLower(file), "/") {
		if strings.HasPrefix(part, ".") || part == "etc" || part == "smoke" || part == "testdata" || part == "service.profile" {
			return false
		}
		switch path.Ext(part) {
		case ".key", ".pem", ".p12", ".pfx", ".env", ".log":
			return false
		}
	}
	return true
}

func copyContext(files []string, dest string) (err error) {
	root, err := os.OpenRoot(dest)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		if err := root.MkdirAll(path.Dir(file), 0755); err != nil {
			return err
		}
		if err := root.WriteFile(file, data, 0644); err != nil {
			return err
		}
	}
	return nil
}
