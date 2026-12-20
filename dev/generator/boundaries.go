package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
)

func checkBoundaries(modulePath string) error {
	for _, profile := range []struct {
		name string
		env  []string
	}{
		{"native", nil},
		{"linux/amd64", []string{"GOOS=linux", "GOARCH=amd64", "GOAMD64=v1", "CGO_ENABLED=0"}},
	} {
		for _, tags := range []string{"", "foundation", "smoke", "data", "messaging"} {
			if err := checkImports(modulePath, tags, profile.env); err != nil {
				return fmt.Errorf("%s tags=%q: %w", profile.name, tags, err)
			}
		}
	}
	return nil
}

func checkImports(modulePath, tags string, env []string) error {
	cmd := exec.Command("go", "list", "-mod=readonly", "-deps", "-test", "-tags="+tags,
		"-json=Name,ImportPath,ForTest,Imports,Error,DepsErrors,Module,Incomplete", "./...")
	cmd.Env = append(append(cmd.Environ(), "GOFLAGS=", "GOWORK=off"), env...)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("go list: %w", err)
	}
	graph := make(map[string][]string)
	owners := make(map[string]string)
	var roots []string
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var pkg struct {
			Name, ImportPath, ForTest string
			Imports                   []string
			Incomplete                bool
			Error                     *struct{}
			DepsErrors                []struct{}
			Module                    *struct{ Replace *struct{} }
		}
		if err := dec.Decode(&pkg); err == io.EOF {
			break
		} else if err != nil {
			return fmt.Errorf("go list: %w", err)
		}
		path := pkg.ImportPath
		if path == "" || pkg.Incomplete || pkg.Error != nil || len(pkg.DepsErrors) > 0 || pkg.Module != nil && pkg.Module.Replace != nil {
			return fmt.Errorf("go list: invalid, incomplete or replaced package %q", path)
		}
		graph[path] = pkg.Imports
		owner, _, _ := strings.Cut(path, " [")
		if owner == pkg.ForTest+"_test" {
			owner = pkg.ForTest
		}
		owners[path] = owner
		synthetic := pkg.Name == "main" && strings.HasSuffix(path, ".test")
		if strings.HasPrefix(owner, modulePath+"/") && !synthetic {
			roots = append(roots, path)
		}
	}
	return verifyImportPaths(modulePath, roots, graph, owners)
}

func verifyImportPaths(modulePath string, roots []string, graph map[string][]string, owners map[string]string) error {
	for _, root := range roots {
		prev := map[string]string{root: ""}
		queue := []string{root}
		for len(queue) > 0 {
			next := queue[0]
			queue = queue[1:]
			for _, dep := range graph[next] {
				if _, seen := prev[dep]; seen {
					continue
				}
				prev[dep] = next
				if forbiddenImport(modulePath, owners[root], owners[dep]) {
					var path []string
					for p := dep; p != ""; p = prev[p] {
						path = append(path, p)
					}
					slices.Reverse(path)
					return fmt.Errorf("%s must not import %s: %s", owners[root], owners[dep], strings.Join(path, " -> "))
				}
				queue = append(queue, dep)
			}
		}
	}
	return nil
}

func forbiddenImport(modulePath, from, to string) bool {
	source := packageOwner(modulePath, from)
	target := packageOwner(modulePath, to)
	service := strings.HasPrefix(target, "services/")
	if service && source == "tests" {
		return true
	}
	if service && strings.HasPrefix(from, modulePath+"/"+source+"/smoke/") {
		return !strings.HasPrefix(to, modulePath+"/"+source+"/smoke/")
	}
	if target == "dev" || target == "tests" {
		return strings.HasPrefix(source, "services/") || strings.HasPrefix(source, "internal/")
	}
	switch source {
	case "internal/platform":
		return service || target == "internal/gen"
	case "internal/gen":
		return service
	case "internal/shared":
		return service || target == "internal/gen" || target == "internal/platform"
	default:
		return service && strings.HasPrefix(source, "services/") && source != target
	}
}

func packageOwner(modulePath, path string) string {
	local, ok := strings.CutPrefix(path, modulePath+"/")
	if !ok {
		return ""
	}
	root, rest, ok := strings.Cut(local, "/")
	if root == "dev" || root == "tests" {
		return root
	}
	if !ok {
		return ""
	}
	name, _, _ := strings.Cut(rest, "/")
	return root + "/" + name
}
