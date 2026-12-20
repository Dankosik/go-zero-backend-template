package main

import (
	"crypto/sha256"
	"debug/buildinfo"
	"debug/elf"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"runtime"
	"strings"

	"example.com/backend/dev/internal/profile"
)

func (p platform) goBuild(args ...string) error {
	flags := []string{"build", "-mod=readonly", "-trimpath", "-buildvcs=false", "-pgo=off"}
	return p.goCommand(append(flags, args...)...).Run()
}

func (p platform) buildAll(inv inventory) error {
	if err := p.goBuild("./..."); err != nil {
		return err
	}
	for _, tool := range inv.Tools {
		if err := p.build(inv.module, target{ID: "_tools/" + tool, Package: "./" + tool}); err != nil {
			return err
		}
	}
	for _, t := range inv.Targets {
		if err := p.build(inv.module, t); err != nil {
			return err
		}
	}
	return nil
}

func (p platform) build(module string, t target) (err error) {
	dir := ""
	for part := range strings.SplitSeq(p.output+"/"+t.ID, "/") {
		dir = path.Join(dir, part)
		if err := os.Mkdir(dir, 0755); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
		if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
			return fmt.Errorf("%s: expected a directory without symlinks", dir)
		}
	}
	stage, err := os.MkdirTemp(dir, ".build-*")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()
	file := stage + "/app"
	if err := p.goBuild("-o", file, t.Package); err != nil {
		return fmt.Errorf("build %s: %w", t.ID, err)
	}
	binary, err := p.verify(file, module, t.Package)
	if err != nil {
		return fmt.Errorf("verify %s: %w", t.ID, err)
	}
	if err := os.Rename(file, dir+"/app"); err != nil {
		return err
	}
	_, err = fmt.Fprintf(os.Stderr, "%s  %s/app\n", binary.SHA256, dir)
	return err
}

type executable struct {
	BuildInfo *buildinfo.BuildInfo
	SHA256    string
}

func inspectImage(module, id, dir string) (*executable, error) {
	service, command, ok := strings.Cut(id, "/")
	if !ok || !profile.ValidCommand(service) || !profile.ValidCommand(command) {
		return nil, fmt.Errorf("invalid image target %q", id)
	}
	for _, name := range []string{"app", "ca.crt"} {
		info, err := os.Lstat(path.Join(dir, name))
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() || info.Size() == 0 {
			return nil, fmt.Errorf("expected a nonempty regular file for %s", name)
		}
	}
	return linux.verify(path.Join(dir, "app"), module, "services/"+service+"/cmd/"+command)
}

func (p platform) verify(file, module, pkg string) (result *executable, err error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := buildinfo.Read(f)
	if err != nil {
		return nil, err
	}
	if info.GoVersion != runtime.Version() {
		return nil, fmt.Errorf("expected Go toolchain %s, got %q", runtime.Version(), info.GoVersion)
	}
	if info.Main.Path != module || info.Path != path.Join(module, pkg) {
		return nil, fmt.Errorf("unexpected Go module %q or command %q", info.Main.Path, info.Path)
	}
	settings := make(map[string]string)
	for _, setting := range info.Settings {
		if _, ok := settings[setting.Key]; ok {
			return nil, fmt.Errorf("duplicate Go build setting %q", setting.Key)
		}
		settings[setting.Key] = setting.Value
	}
	if settings["GOOS"] != p.os || settings["GOARCH"] != p.arch {
		return nil, fmt.Errorf("expected a %s/%s Go executable", p.os, p.arch)
	}
	if p == linux {
		if settings["CGO_ENABLED"] != "0" || settings["GOAMD64"] != "v1" {
			return nil, fmt.Errorf("expected CGO_ENABLED=0 and GOAMD64=v1, got CGO_ENABLED=%q and GOAMD64=%q",
				settings["CGO_ENABLED"], settings["GOAMD64"])
		}
		bin, err := elf.NewFile(f)
		if err != nil {
			return nil, err
		}
		if bin.Machine != elf.EM_X86_64 || bin.Type != elf.ET_EXEC {
			return nil, fmt.Errorf("expected EM_X86_64 ET_EXEC, got %s %s", bin.Machine, bin.Type)
		}
		for _, prog := range bin.Progs {
			if prog.Type == elf.PT_INTERP || prog.Type == elf.PT_DYNAMIC {
				return nil, fmt.Errorf("unexpected ELF segment %s", prog.Type)
			}
		}
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, f); err != nil {
		return nil, err
	}
	return &executable{BuildInfo: info, SHA256: fmt.Sprintf("%x", hash.Sum(nil))}, nil
}
