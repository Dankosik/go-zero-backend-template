package main

import (
	"crypto/sha256"
	"debug/buildinfo"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"example.com/backend/dev/internal/profile"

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

func runServices(args []string, extraUsage string) error {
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

	installed, err := profile.Installed(path)
	if err != nil {
		return err
	}
	var outputs plan
	switch {
	case len(args) >= 3 && args[0] == "add-worker":
		owner, _, err := loadProfile(path, args[1])
		if err != nil {
			return err
		}
		if err := owner.addWorker(&outputs, args[2], args[3:], installed); err != nil {
			return err
		}
		return outputs.apply(".", false)
	case len(args) >= 3 && args[0] == "add-service":
		s := service{Module: path, Service: profile.Service{Name: args[1], Kind: args[2]}}
		if err := s.configure(args[3:], installed); err != nil {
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
		events, err := eventVersions()
		if err != nil {
			return err
		}
		for _, file := range profiles {
			s, hash, err := loadProfile(path, filepath.Base(filepath.Dir(file)))
			if err != nil {
				return fmt.Errorf("%s: %w", file, err)
			}
			if err := s.checkSelection(installed); err != nil {
				return fmt.Errorf("%s: %w", file, err)
			}
			s.EventVersions = events[s.Name]
			delete(events, s.Name)
			if err := s.render(&outputs, hash); err != nil {
				return fmt.Errorf("%s: %w", file, err)
			}
		}
		for owner := range events {
			return fmt.Errorf("api/events/%s: missing producer service.profile", owner)
		}
		if err := outputs.apply(".", check); err != nil {
			return err
		}
		if check {
			return checkBoundaries(path)
		}
		return nil
	default:
		return errors.New("use " + extraUsage + "add-service NAME api|rpc|worker [--rpc-client=NAME] [--jobs] [--outbox] [--inbox] [--idempotency], add-worker NAME COMMAND [--jobs] [--outbox] [--inbox] [--preview], generate, check or verify-tools")
	}
}

type service struct {
	profile.Service
	Module        string            `json:"-"`
	Remote        bool              `json:"-"`
	Command       string            `json:"-"`
	Reconcile     bool              `json:"-"`
	EventVersions map[string]string `json:"-"`
}

func digest(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

func loadProfile(modulePath, name string) (service, string, error) {
	s, data, err := profile.Load(name)
	if err != nil {
		return service{}, "", err
	}
	return service{Service: s, Module: modulePath}, digest(data), nil
}
