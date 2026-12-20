package main

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"os"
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

func runServices(args []string, extraUsage string) error {
	verify := len(args) > 0 && args[0] == "verify-tools"
	apiOnly := len(args) == 2 && args[1] == "--api"
	if verify && !apiOnly {
		for _, name := range args[1:] {
			if toolPackages[name] == "" {
				return fmt.Errorf("unknown Go tool %q", name)
			}
		}
	}
	data, err := os.ReadFile("go.mod")
	if err != nil {
		return err
	}
	mod, err := modfile.Parse("go.mod", data, nil)
	if err != nil {
		return err
	}
	var goVersion string
	if mod.Go != nil {
		goVersion = mod.Go.Version
	}
	if verify {
		if len(args) == 1 {
			return verifyTools(goVersion, rpcTools, false)
		}
		if apiOnly {
			return verifyTools(goVersion, apiTools, false)
		}
		return verifyGoTools(goVersion, args[1:]...)
	}
	if mod.Module == nil {
		return errors.New("go.mod: missing module directive")
	}
	path := mod.Module.Mod.Path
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
		if err := verifyTools(goVersion, goOnly, false); err != nil {
			return err
		}
		owner, _, err := loadProfile(path, args[1])
		if err != nil {
			return err
		}
		if err := owner.addWorker(&outputs, args[2], args[3:], installed); err != nil {
			return err
		}
		return outputs.apply(".", false)
	case len(args) >= 3 && args[0] == "add-service":
		s := service{Module: path, goVersion: goVersion, Service: profile.Service{Name: args[1], Kind: args[2]}}
		if err := s.configure(args[3:], installed); err != nil {
			return err
		}
		if _, err := os.Lstat("services/" + s.Name); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("service directory unavailable: %s", s.Name)
		}
		if err := verifyTools(goVersion, s.tools(), false); err != nil {
			return err
		}
		if err := s.render(&outputs, ""); err != nil {
			return err
		}
		return outputs.apply(".", false)
	case len(args) == 1 && (args[0] == "generate" || args[0] == "check"):
		check := args[0] == "check"
		owners, events, err := discoverOwners()
		if err != nil {
			return err
		}
		type input struct {
			service    service
			file, hash string
		}
		var inputs []input
		need := goOnly
		for _, owner := range owners {
			file := "services/" + owner + "/service.profile"
			s, hash, err := loadProfile(path, owner)
			if err != nil {
				return fmt.Errorf("%s: %w", file, err)
			}
			if err := s.checkSelection(installed); err != nil {
				return fmt.Errorf("%s: %w", file, err)
			}
			s.goVersion = goVersion
			s.EventVersions = events[owner]
			need = max(need, s.tools())
			inputs = append(inputs, input{s, file, hash})
		}
		if err := verifyTools(goVersion, need, len(events) != 0); err != nil {
			return err
		}
		for _, in := range inputs {
			if err := in.service.render(&outputs, in.hash); err != nil {
				return fmt.Errorf("%s: %w", in.file, err)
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
		return errors.New("use " + extraUsage + "add-service NAME api|rpc|worker [--rpc-client=NAME] [--jobs] [--outbox] [--inbox] [--idempotency], add-worker NAME COMMAND [--jobs] [--outbox] [--inbox] [--preview], generate, check or verify-tools [--api]")
	}
}

func discoverOwners() ([]string, map[string]map[string]string, error) {
	owners := make(profile.Owners)
	events := make(map[string]map[string]string)
	for _, root := range []string{"services", "api/http", "api/proto", "api/events"} {
		err := walkOptional(root, func(file string, entry fs.DirEntry) error {
			owners.Observe(strings.Split(file, "/"), !entry.IsDir())
			if root == "api/events" && !entry.IsDir() && strings.HasSuffix(file, ".proto") {
				owner, version, err := profile.EventSource(file)
				if err != nil {
					return err
				}
				if events[owner] == nil {
					events[owner] = make(map[string]string)
				}
				events[owner][strings.TrimPrefix(file, "api/events/")] = version
			}
			return nil
		})
		if err != nil {
			return nil, nil, err
		}
	}
	names, err := owners.Names()
	return names, events, err
}

func walkOptional(root string, visit func(string, fs.DirEntry) error) error {
	return filepath.WalkDir(root, func(file string, entry fs.DirEntry, err error) error {
		if file == root && errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if !entry.IsDir() && !entry.Type().IsRegular() {
			return fmt.Errorf("%s: symlinks and special files are unsupported", file)
		}
		return visit(filepath.ToSlash(file), entry)
	})
}

type service struct {
	profile.Service
	goVersion     string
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
