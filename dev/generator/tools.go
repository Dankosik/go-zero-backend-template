package main

import (
	"debug/buildinfo"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime/debug"
	"slices"
	"strings"

	"golang.org/x/mod/modfile"
)

type toolset int

const (
	goOnly toolset = iota
	apiTools
	peerTools
	rpcTools
)

func (s service) tools() toolset {
	switch {
	case s.Kind == "rpc":
		return rpcTools
	case s.Client != "":
		return peerTools
	case s.Kind == "api":
		return apiTools
	default:
		return goOnly
	}
}

func verifyTools(need toolset) error {
	if err := verifyVersion("go", "version", "go version go1.27.5 "); err != nil || need == goOnly {
		return err
	}
	if need >= peerTools {
		if err := verifyVersion("buf", "--version", "1.76.0"); err != nil {
			return err
		}
	}
	if need == rpcTools {
		if err := verifyVersion("protoc", "--version", "libprotoc 37.0"); err != nil {
			return err
		}
		return verifyGoTools("goctl", "protoc-gen-go", "protoc-gen-go-grpc")
	}
	return verifyGoTools("goctl")
}

func verifyVersion(name, flag, want string) error {
	out, err := exec.Command(name, flag).Output()
	got := strings.TrimSpace(string(out))
	if err != nil {
		return fmt.Errorf("require %s: %w", name, err)
	}
	if !(got == want || strings.HasSuffix(want, " ") && strings.HasPrefix(got, want)) {
		return fmt.Errorf("require %s %s, got %q (run mise install and just tools)", name, want, got)
	}
	return nil
}

const toolManifest = "dev/tools/go.mod"

var toolPackages = map[string]string{
	"goctl":              "github.com/zeromicro/go-zero/tools/goctl",
	"protoc-gen-go":      "google.golang.org/protobuf/cmd/protoc-gen-go",
	"protoc-gen-go-grpc": "google.golang.org/grpc/cmd/protoc-gen-go-grpc",
	"govulncheck":        "golang.org/x/vuln/cmd/govulncheck",
}

func parseToolModule(data []byte) (*modfile.File, error) {
	mod, err := modfile.Parse(toolManifest, data, nil)
	if err != nil {
		return nil, err
	}
	if mod.Module == nil || mod.Go == nil || len(mod.Replace) != 0 || len(mod.Tool) != len(toolPackages) {
		return nil, errors.New("dev/tools/go.mod: expected four pinned tools without replacements")
	}
	for _, pkg := range toolPackages {
		if !slices.ContainsFunc(mod.Tool, func(t *modfile.Tool) bool { return t.Path == pkg }) {
			return nil, fmt.Errorf("%s: missing tool %s", toolManifest, pkg)
		}
	}
	return mod, nil
}

func verifyGoTools(names ...string) error {
	data, err := os.ReadFile(toolManifest)
	if err != nil {
		return err
	}
	mod, err := parseToolModule(data)
	if err != nil {
		return err
	}
	versions := make(map[string]string)
	for _, dep := range mod.Require {
		versions[dep.Mod.Path] = dep.Mod.Version
	}
	data, err = os.ReadFile("dev/tools/go.sum")
	if err != nil {
		return err
	}
	sums := strings.Split(string(data), "\n")
	for _, name := range names {
		path, err := exec.LookPath(name)
		if err != nil {
			return fmt.Errorf("require %s: %w", name, err)
		}
		info, err := buildinfo.ReadFile(path)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if info.Path != toolPackages[name] || info.GoVersion != "go"+mod.Go.Version ||
			info.Main.Path != info.Path && info.Main.Path+"/cmd/"+name != info.Path {
			return fmt.Errorf("%s: package or Go version differs from %s", name, toolManifest)
		}
		for _, dep := range append(info.Deps, &info.Main) {
			if dep.Replace != nil || versions[dep.Path] != dep.Version ||
				!slices.Contains(sums, dep.Path+" "+dep.Version+" "+dep.Sum) {
				return fmt.Errorf("%s: unverified module %s %s, reinstall from dev/tools", name, dep.Path, dep.Version)
			}
		}
		want := name + " " + strings.TrimPrefix(info.Main.Version, "v")
		switch name {
		case "goctl":
			for _, pkg := range []string{"golang.org/x/net", "go.opentelemetry.io/otel", "go.opentelemetry.io/otel/sdk"} {
				if !slices.ContainsFunc(info.Deps, func(d *debug.Module) bool { return d.Path == pkg }) {
					return fmt.Errorf("goctl: missing linked module %s", pkg)
				}
			}
			want = "goctl version " + strings.TrimPrefix(info.Main.Version, "v") + " "
		case "protoc-gen-go":
			want = name + " " + info.Main.Version
		case "govulncheck":
			continue
		}
		if err := verifyVersion(name, "--version", want); err != nil {
			return err
		}
	}
	return nil
}
