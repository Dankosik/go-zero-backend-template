package main

import (
	"debug/buildinfo"
	"fmt"
	"os"
	"os/exec"
	"runtime/debug"
	"slices"
	"strings"

	"example.com/backend/dev/internal/profile"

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

type versionMatch uint8

const (
	versionExact versionMatch = iota
	versionPrefix
)

func verifyTools(goVersion string, need toolset, events bool) error {
	if goVersion == "" {
		return fmt.Errorf("go.mod: missing go directive")
	}
	if err := verifyVersion("go", "version", "go version go"+goVersion, versionPrefix); err != nil || need == goOnly && !events {
		return err
	}
	if need >= peerTools || events {
		if err := verifyVersion("buf", "--version", "1.76.0", versionExact); err != nil {
			return err
		}
	}
	if need == rpcTools {
		if err := verifyVersion("protoc", "--version", "libprotoc 37.0", versionExact); err != nil {
			return err
		}
		return verifyGoTools(goVersion, "goctl", "protoc-gen-go", "protoc-gen-go-grpc")
	}
	if need == goOnly {
		return verifyGoTools(goVersion, "protoc-gen-go")
	}
	if events {
		return verifyGoTools(goVersion, "goctl", "protoc-gen-go")
	}
	return verifyGoTools(goVersion, "goctl")
}

func verifyVersion(name, flag, want string, match versionMatch) error {
	cmd := exec.Command(name, flag)
	if name == "go" {
		profile.ConfigureGo(cmd)
	}
	out, err := cmd.Output()
	got := strings.TrimSpace(string(out))
	if err != nil {
		return fmt.Errorf("require %s: %w", name, err)
	}
	matched := got == want
	if match == versionPrefix {
		want += " "
		matched = strings.HasPrefix(got, want)
	}
	if !matched {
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
		return nil, fmt.Errorf("%s: expected %d pinned tools without replacements", toolManifest, len(toolPackages))
	}
	for _, pkg := range toolPackages {
		if !slices.ContainsFunc(mod.Tool, func(t *modfile.Tool) bool { return t.Path == pkg }) {
			return nil, fmt.Errorf("%s: missing tool %s", toolManifest, pkg)
		}
	}
	return mod, nil
}

func verifyGoTools(goVersion string, names ...string) error {
	data, err := os.ReadFile(toolManifest)
	if err != nil {
		return err
	}
	mod, err := parseToolModule(data)
	if err != nil {
		return err
	}
	if mod.Go.Version != goVersion {
		return fmt.Errorf("%s: Go version %q differs from go.mod %q", toolManifest, mod.Go.Version, goVersion)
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
		if err := verifyGoTool(name, "go"+mod.Go.Version, versions, sums); err != nil {
			return err
		}
	}
	return nil
}

func verifyGoTool(name, goVersion string, versions map[string]string, sums []string) error {
	path, err := exec.LookPath(name)
	if err != nil {
		return fmt.Errorf("require %s: %w", name, err)
	}
	info, err := buildinfo.ReadFile(path)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	const mismatch = "%s: package or Go version differs from " + toolManifest
	if want := toolPackages[name]; info.Path != want {
		return fmt.Errorf(mismatch+", expected package %q, got %q", name, want, info.Path)
	}
	if info.GoVersion != goVersion {
		return fmt.Errorf(mismatch+", expected Go version %q, got %q", name, goVersion, info.GoVersion)
	}
	if info.Main.Path != info.Path && info.Main.Path+"/cmd/"+name != info.Path {
		return fmt.Errorf(mismatch+", main module %q does not match package %q", name, info.Main.Path, info.Path)
	}
	for _, dep := range append(info.Deps, &info.Main) {
		if dep.Replace != nil || versions[dep.Path] != dep.Version ||
			!slices.Contains(sums, dep.Path+" "+dep.Version+" "+dep.Sum) {
			return fmt.Errorf("%s: unverified module %s %s, reinstall from dev/tools", name, dep.Path, dep.Version)
		}
	}
	switch name {
	case "goctl":
		for _, pkg := range []string{"golang.org/x/net", "go.opentelemetry.io/otel", "go.opentelemetry.io/otel/sdk"} {
			if !slices.ContainsFunc(info.Deps, func(d *debug.Module) bool { return d.Path == pkg }) {
				return fmt.Errorf("goctl: missing linked module %s", pkg)
			}
		}
		return verifyVersion(name, "--version", "goctl version "+strings.TrimPrefix(info.Main.Version, "v"), versionPrefix)
	case "protoc-gen-go":
		return verifyVersion(name, "--version", name+" "+info.Main.Version, versionExact)
	case "govulncheck":
		return nil
	default:
		return verifyVersion(name, "--version", name+" "+strings.TrimPrefix(info.Main.Version, "v"), versionExact)
	}
}
