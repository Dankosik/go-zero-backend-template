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
	"strconv"
	"strings"
	"testing/fstest"
)

type source struct {
	Version int64  `json:"version"`
	Name    string `json:"name"`
	SHA256  string `json:"sha256"`
}

type manifest struct {
	Owner    string   `json:"owner"`
	Target   string   `json:"target"`
	Revision string   `json:"revision"`
	Image    string   `json:"image"`
	Binary   string   `json:"binary"`
	Check    string   `json:"check"`
	Files    []source `json:"files"`
}

var (
	errBundle  = errors.New("migration_bundle")
	fileName   = regexp.MustCompile(`^([0-9]{5})_[a-z][a-z0-9_]*\.sql$`)
	commitName = regexp.MustCompile(`^[a-f0-9]{40}$`)
	digestName = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
)

func digest(b []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(b)) }

func catalog(files fstest.MapFS) ([]source, error) {
	var entries []source
	for name, file := range files {
		match := fileName.FindStringSubmatch(name)
		if match == nil {
			return nil, errSources
		}
		version, err := strconv.ParseInt(match[1], 10, 64)
		if err != nil || version == 0 {
			return nil, errSources
		}
		entries = append(entries, source{version, name, digest(file.Data)})
	}
	slices.SortFunc(entries, func(a, b source) int { return strings.Compare(a.Name, b.Name) })
	for i := 1; i < len(entries); i++ {
		if entries[i].Version == entries[i-1].Version {
			return nil, errSources
		}
	}
	if len(entries) == 0 {
		return nil, errSources
	}
	return entries, nil
}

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

func admission(owner string, files []source, args []string) (string, string, error) {
	const record = "manifest.json"
	if len(args) == 0 {
		if _, err := os.Lstat(record); !errors.Is(err, os.ErrNotExist) {
			return "", "", errBundle
		}
		return "local", "", nil
	}
	if len(args) != 4 || args[0] != "--release" || !commitName.MatchString(args[1]) || !digestName.MatchString(args[2]) || !digestName.MatchString(args[3]) {
		return "", "", errBundle
	}
	data, err := regularFile(record)
	if err != nil || digest(data) != args[3] {
		return "", "", errBundle
	}
	var m manifest
	if json.Unmarshal(data, &m, json.RejectUnknownMembers(true)) != nil || m.Owner != owner || m.Revision != args[1] || m.Image != args[2] || !slices.Equal(m.Files, files) {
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
	return args[3], string(check), nil
}
