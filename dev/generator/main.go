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
	if len(args) > 0 && args[0] == "verify-tools" {
		if len(args) == 1 {
			return verifyTools(rpcTools)
		}
		if len(args) == 2 && args[1] == "--api" {
			return verifyTools(apiTools)
		}
		for _, name := range args[1:] {
			if toolPackages[name] == "" {
				return fmt.Errorf("unknown Go tool %q", name)
			}
		}
		return verifyGoTools(args[1:]...)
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
		s := service{Module: path, Service: profile.Service{Name: args[1], Kind: args[2]}}
		if len(args) == 4 {
			client, ok := strings.CutPrefix(args[3], "--rpc-client=")
			if !ok || client == "" {
				return errors.New("expected --rpc-client=name")
			}
			s.Client = client
		}
		if err := s.Validate(); err != nil {
			return err
		}
		if _, err := os.Lstat("services/" + s.Name); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("service directory unavailable: %s", s.Name)
		}
		if err := verifyTools(s.tools()); err != nil {
			return err
		}
		if err := s.render(&outputs, ""); err != nil {
			return err
		}
		return outputs.apply(".", false)
	case len(args) == 1 && (args[0] == "generate" || args[0] == "check"):
		check := args[0] == "check"
		owners, err := discoverOwners()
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
			need = max(need, s.tools())
			inputs = append(inputs, input{s, file, hash})
		}
		if err := verifyTools(need); err != nil {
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
		return errors.New("use " + extraUsage + "add-service NAME api|rpc|worker [--rpc-client=NAME], generate, check or verify-tools [--api]")
	}
}

func discoverOwners() ([]string, error) {
	owners := make(profile.Owners)
	for _, root := range []string{"services", "api/http", "api/proto"} {
		err := walkOptional(root, func(file string, entry fs.DirEntry) error {
			owners.Observe(strings.Split(file, "/"), !entry.IsDir())
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return owners.Names()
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
	Module string `json:"-"`
	Remote bool   `json:"-"`
}

func digest(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

func loadProfile(modulePath, name string) (service, string, error) {
	s, data, err := profile.Load(name)
	if err != nil {
		return service{}, "", err
	}
	return service{Service: s, Module: modulePath}, digest(data), nil
}
