package main

import (
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/json/v2"
	"errors"
	"fmt"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"

	"golang.org/x/mod/modfile"
	"golang.org/x/mod/module"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func verifyTools() error {
	for _, tool := range []struct{ name, flag, want string }{
		{"go", "version", "go version go1.27.5 "},
		{"goctl", "--version", "goctl version 1.11.0 "},
		{"protoc", "--version", "libprotoc 37.0"},
		{"protoc-gen-go", "--version", "protoc-gen-go v1.36.12"},
		{"protoc-gen-go-grpc", "--version", "protoc-gen-go-grpc 1.6.2"},
		{"buf", "--version", "1.76.0"},
	} {
		out, err := exec.Command(tool.name, tool.flag).Output()
		got := strings.TrimSpace(string(out))
		if err != nil || !(got == tool.want || strings.HasSuffix(tool.want, " ") && strings.HasPrefix(got, tool.want)) {
			return fmt.Errorf("require %s %s, got %q (run mise install and just tools)", tool.name, tool.want, got)
		}
	}
	path, err := exec.LookPath("goctl")
	if err != nil {
		return err
	}
	info, err := buildinfo.ReadFile(path)
	if err != nil {
		return err
	}
	required := map[string]string{
		"golang.org/x/net":             "v0.65.0",
		"go.opentelemetry.io/otel":     "v1.48.0",
		"go.opentelemetry.io/otel/sdk": "v1.48.0",
	}
	for _, dep := range info.Deps {
		if dep.Replace == nil && required[dep.Path] == dep.Version {
			delete(required, dep.Path)
		}
	}
	if info.GoVersion != "go1.27.5" || info.Main.Version != "v1.11.0" || len(required) != 0 {
		return errors.New("goctl build differs from the pinned toolchain or security updates, run just tools")
	}
	return nil
}

func run(args []string) error {
	if len(args) == 3 && args[0] == "new-project" {
		return newProject(args[1], args[2])
	}
	if err := verifyTools(); err != nil {
		return err
	}
	if len(args) == 1 && args[0] == "verify-tools" {
		return nil
	}
	mod, err := os.ReadFile("go.mod")
	if err != nil {
		return err
	}
	path := modfile.ModulePath(mod)
	if err := module.CheckPath(path); err != nil {
		return err
	}

	const lock = ".foundation.lock"
	if err := os.Mkdir(lock, 0700); err != nil {
		return fmt.Errorf("exclusive generation requires an unused %s: %w", lock, err)
	}
	defer os.Remove(lock)

	var outputs plan
	switch {
	case len(args) >= 3 && len(args) <= 4 && args[0] == "add-service":
		s := service{Module: path, Name: args[1], Kind: args[2]}
		if len(args) == 4 {
			client, ok := strings.CutPrefix(args[3], "--rpc-client=")
			if !ok || client == "" {
				return errors.New("expected --rpc-client=name")
			}
			s.Client = client
		}
		if err := s.validate(); err != nil {
			return err
		}
		if _, err := os.Lstat("services/" + s.Name); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("service directory unavailable: %s", s.Name)
		}
		if err := s.render(&outputs, ""); err != nil {
			return err
		}
		return outputs.apply(".", false)
	case len(args) == 1 && (args[0] == "generate" || args[0] == "check"):
		check := args[0] == "check"
		profiles, err := filepath.Glob("services/*/service.profile")
		if err != nil {
			return err
		}
		for _, file := range profiles {
			s, hash, err := loadProfile(path, filepath.Base(filepath.Dir(file)))
			if err != nil {
				return fmt.Errorf("%s: %w", file, err)
			}
			if err := s.render(&outputs, hash); err != nil {
				return fmt.Errorf("%s: %w", file, err)
			}
		}
		if err := outputs.apply(".", check); err != nil {
			return err
		}
		if check {
			return checkBoundaries(path)
		}
		return nil
	default:
		return errors.New("use new-project MODULE DEST, add-service NAME api|rpc|worker [--rpc-client=NAME], generate, check or verify-tools")
	}
}

type service struct {
	Module    string            `json:"-"`
	Name      string            `json:"name"`
	Kind      string            `json:"kind"`
	Client    string            `json:"rpcClient,omitempty"`
	Generated map[string]string `json:"generated,omitempty"`
	Scaffolds []string          `json:"scaffolds,omitempty"`
	Remote    bool              `json:"-"`
}

var validName = regexp.MustCompile("^[a-z][a-z0-9]{0,30}$")

func (s service) validate() error {
	if !validName.MatchString(s.Name) || token.IsKeyword(s.Name) || s.Name == "internal" || s.Name == "vendor" || s.Name == "testdata" {
		return fmt.Errorf("invalid service name %q", s.Name)
	}
	if s.Kind != "api" && s.Kind != "rpc" && s.Kind != "worker" {
		return errors.New("expected api, rpc or worker")
	}
	if s.Client != "" && (s.Kind != "api" || s.Client == s.Name || !validName.MatchString(s.Client)) {
		return errors.New("only APIs can select a distinct RPC peer")
	}
	return nil
}

func digest(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

func loadProfile(modulePath, name string) (service, string, error) {
	var s service
	if !validName.MatchString(name) {
		return s, "", errors.New("invalid profile directory")
	}
	data, err := os.ReadFile("services/" + name + "/service.profile")
	if err != nil {
		return s, "", err
	}
	if err := json.Unmarshal(data, &s, json.RejectUnknownMembers(true)); err != nil {
		return s, "", err
	}
	if s.Name != name {
		return s, "", errors.New("profile path mismatch")
	}
	s.Module = modulePath
	return s, digest(data), s.validate()
}
