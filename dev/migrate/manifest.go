package main

import (
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"example.com/backend/dev/internal/profile"
)

type source struct {
	Version int64  `json:"version"`
	Name    string `json:"name"`
	SHA256  string `json:"sha256"`
}

type manifest struct {
	Profile
	Owner    string   `json:"owner"`
	Target   string   `json:"target"`
	Revision string   `json:"revision"`
	Image    string   `json:"image"`
	Binary   string   `json:"binary"`
	Check    string   `json:"check"`
	Files    []source `json:"files"`
}

type Profile struct {
	Roles []string      `json:"roles"`
	River *riverRelease `json:"river,omitzero"`
}

type riverRelease struct {
	Line   string   `json:"line"`
	Module string   `json:"module"`
	Target int      `json:"target"`
	Files  []source `json:"files"`
}

func releaseProfile(roles []string, enabled bool) (Profile, error) {
	selection := profile.Database{Roles: roles, River: enabled}
	if !selection.Valid() {
		return Profile{}, errBundle
	}
	p := Profile{Roles: roles}
	if enabled {
		if river == nil {
			return Profile{}, errBundle
		}
		var err error
		if p.River, err = river.plan(); err != nil {
			return Profile{}, errBundle
		}
	}
	return p, nil
}

func localProfile(owner string) (Profile, error) {
	selection, data, err := profile.LoadDatabase(owner)
	if err != nil {
		return Profile{}, errBundle
	}
	if data == nil {
		return releaseProfile([]string{"app"}, false)
	}
	return releaseProfile(selection.Roles, selection.River)
}

func (p Profile) valid() bool {
	want, err := releaseProfile(p.Roles, p.River != nil)
	if err != nil {
		return false
	}
	r, w := p.River, want.River
	return r == nil || r.Line == w.Line && r.Module == w.Module && r.Target == w.Target && slices.Equal(r.Files, w.Files)
}

var (
	errBundle  = errors.New("migration_bundle")
	commitName = regexp.MustCompile(`^[a-f0-9]{40}$`)
	digestName = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
)

func digest(b []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(b)) }

func executableDigest() (string, error) {
	path, err := os.Executable()
	if err != nil {
		return "", errBundle
	}
	f, err := os.Open(path)
	if err != nil {
		return "", errBundle
	}
	hash := sha256.New()
	_, err = io.Copy(hash, f)
	if errors.Join(err, f.Close()) != nil {
		return "", errBundle
	}
	return fmt.Sprintf("sha256:%x", hash.Sum(nil)), nil
}

func regularFile(name string) ([]byte, error) {
	info, err := os.Lstat(name)
	if err != nil || !info.Mode().IsRegular() {
		return nil, errBundle
	}
	data, err := os.ReadFile(name)
	if err != nil || len(data) == 0 {
		return nil, errBundle
	}
	return data, nil
}

func (p *Profile) admission(owner string, files []source, args []string) (string, string, error) {
	const record = "manifest.json"
	if len(args) == 0 {
		if _, err := os.Lstat(record); !errors.Is(err, os.ErrNotExist) {
			return "", "", errBundle
		}
		profile, err := localProfile(owner)
		*p = profile
		return "local", "", err
	}
	if len(args) != 4 || args[0] != "--release" || !commitName.MatchString(args[1]) || !digestName.MatchString(args[2]) || !digestName.MatchString(args[3]) {
		return "", "", errBundle
	}
	data, err := regularFile(record)
	if err != nil || digest(data) != args[3] {
		return "", "", errBundle
	}
	var m manifest
	if json.Unmarshal(data, &m, json.RejectUnknownMembers(true)) != nil || m.Owner != owner || m.Revision != args[1] || m.Image != args[2] || !slices.Equal(m.Files, files) || !m.valid() {
		return "", "", errBundle
	}
	if service, command, ok := strings.Cut(m.Target, "/"); !ok || service != owner || command == "" || strings.Contains(command, "/") {
		return "", "", errBundle
	}
	binary, err := executableDigest()
	if err != nil || m.Binary != binary {
		return "", "", errBundle
	}
	check, err := regularFile(filepath.Join("services", owner, "verify.sql"))
	if err != nil || m.Check != digest(check) || strings.TrimSpace(string(check)) == "" {
		return "", "", errBundle
	}
	*p = m.Profile
	return args[3], string(check), nil
}
