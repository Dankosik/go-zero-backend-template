package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"slices"
	"strings"
)

func (p platform) imageContext(module string, t target, dest string) error {
	packages, err := p.packages(module, t.Package)
	if err != nil {
		return err
	}
	service, _, _ := strings.Cut(t.ID, "/")
	files := []string{"go.mod", "go.sum"}
	found := false
	postgres := false
	for _, pkg := range packages {
		if pkg.Dir == postgresPackage {
			postgres = true
		}
		local, owned := strings.CutPrefix(pkg.Dir, "services/"+service+"/")
		if !strings.HasPrefix(pkg.Dir, "internal/") && !owned {
			return fmt.Errorf("%s: package outside the build context of %s", pkg.Dir, t.ID)
		}
		switch dir, _, _ := strings.Cut(local, "/"); dir {
		case "etc", "smoke":
			return fmt.Errorf("%s: excluded package", pkg.Dir)
		}
		if "./"+pkg.Dir == t.Package && pkg.Name == "main" {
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
	if err := t.checkPostgres(postgres); err != nil {
		return err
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
