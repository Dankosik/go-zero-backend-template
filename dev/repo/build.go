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
	"strings"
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
	hash, err := p.verify(file, module, t.Package)
	if err != nil {
		return fmt.Errorf("verify %s: %w", t.ID, err)
	}
	if err := os.Rename(file, dir+"/app"); err != nil {
		return err
	}
	_, err = fmt.Fprintf(os.Stderr, "%s  %s/app\n", hash, dir)
	return err
}

func (p platform) verify(file, module, pkg string) (sum string, err error) {
	f, err := os.Open(file)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := buildinfo.Read(f)
	if err != nil {
		return "", err
	}
	settings := make(map[string]string)
	for _, setting := range info.Settings {
		settings[setting.Key] = setting.Value
	}
	if info.Main.Path != module || info.Path != path.Join(module, pkg) || settings["GOOS"] != p.os || settings["GOARCH"] != p.arch {
		return "", errors.New("unexpected module, command or platform in Go executable")
	}
	if p == linux {
		bin, err := elf.NewFile(f)
		if err != nil {
			return "", err
		}
		if settings["CGO_ENABLED"] != "0" || bin.Machine != elf.EM_X86_64 || bin.Type != elf.ET_EXEC {
			return "", errors.New("expected a linux/amd64 executable without cgo")
		}
		for _, prog := range bin.Progs {
			if prog.Type == elf.PT_INTERP {
				return "", errors.New("unexpected ELF interpreter")
			}
		}
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, f); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", hash.Sum(nil)), nil
}
