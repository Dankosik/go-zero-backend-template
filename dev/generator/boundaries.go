package main

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
)

func checkBoundaries(modulePath string) error {
	const format = `{{.ImportPath}} {{join .Imports " "}} {{join .TestImports " "}} {{join .XTestImports " "}}`
	cmd := exec.Command("go", "list", "-mod=readonly", "-f", format, "./...")
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("go list: %w", err)
	}
	for line := range strings.Lines(string(out)) {
		from, imports, _ := strings.Cut(line, " ")
		for _, dep := range strings.Fields(imports) {
			if forbiddenImport(modulePath, from, dep) {
				return fmt.Errorf("%s must not import %s", from, dep)
			}
		}
	}
	return nil
}

func forbiddenImport(modulePath, from, to string) bool {
	source := packageOwner(modulePath, from)
	target := packageOwner(modulePath, to)
	service := strings.HasPrefix(target, "services/")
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
	if !ok {
		return ""
	}
	name, _, _ := strings.Cut(rest, "/")
	return root + "/" + name
}
