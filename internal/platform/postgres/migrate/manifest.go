package migrate

import (
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

type Source struct {
	Version int64  `json:"version"`
	Name    string `json:"name"`
	SHA256  string `json:"sha256"`
}

func NewSource(version int64, name string, data []byte) Source {
	return Source{Version: version, Name: name, SHA256: digest(data)}
}

type manifest struct {
	Profile
	Owner          string   `json:"owner"`
	Target         string   `json:"target"`
	Revision       string   `json:"revision"`
	Image          string   `json:"image"`
	Binary         string   `json:"binary"`
	Check          string   `json:"check"`
	ExtensionCheck string   `json:"extension_check,omitzero"`
	Files          []Source `json:"files"`
}

type Profile struct {
	Roles []string      `json:"roles"`
	River *RiverRelease `json:"river,omitzero"`
}

type RiverRelease struct {
	Line   string   `json:"line"`
	Module string   `json:"module"`
	Target int      `json:"target"`
	Files  []Source `json:"files"`
}

func (o Options) Plan() (Profile, error) {
	if !slices.Equal(o.Roles, []string{"worker"}) && !slices.Equal(o.Roles, []string{"app", "worker"}) &&
		(o.River != nil || !slices.Equal(o.Roles, []string{"app"})) {
		return Profile{}, ErrBundle
	}
	p := Profile{Roles: slices.Clone(o.Roles)}
	if o.River != nil {
		var err error
		if p.River, err = o.River.Plan(); err != nil || p.River == nil {
			return Profile{}, ErrBundle
		}
	}
	return p, nil
}

func (p Profile) Equal(want Profile) bool {
	if !slices.Equal(p.Roles, want.Roles) || (p.River == nil) != (want.River == nil) {
		return false
	}
	r, w := p.River, want.River
	return r == nil || r.Line == w.Line && r.Module == w.Module && r.Target == w.Target && slices.Equal(r.Files, w.Files)
}

var (
	ErrBundle  = errors.New("migration_bundle")
	commitName = regexp.MustCompile(`^[a-f0-9]{40}$`)
	digestName = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
)

func digest(b []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(b)) }

func executableDigest() (string, error) {
	path, err := os.Executable()
	if err != nil {
		return "", ErrBundle
	}
	f, err := os.Open(path) //nolint:gosec // G304: operator-supplied release manifest path
	if err != nil {
		return "", ErrBundle
	}
	hash := sha256.New()
	_, err = io.Copy(hash, f)
	if errors.Join(err, f.Close()) != nil {
		return "", ErrBundle
	}
	return fmt.Sprintf("sha256:%x", hash.Sum(nil)), nil
}

func regularFile(name string) ([]byte, error) {
	if name == "" || strings.HasSuffix(name, string(os.PathSeparator)) {
		return nil, ErrBundle
	}
	dir, base := filepath.Dir(name), filepath.Base(name)
	if base == "." || base == ".." || base == string(os.PathSeparator) {
		return nil, ErrBundle
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, ErrBundle
	}
	defer func() { _ = root.Close() }()
	info, err := root.Lstat(base)
	if err != nil || !info.Mode().IsRegular() {
		return nil, ErrBundle
	}
	f, err := root.Open(base)
	if err != nil {
		return nil, ErrBundle
	}
	openedInfo, err := f.Stat()
	if err != nil || !openedInfo.Mode().IsRegular() || !os.SameFile(info, openedInfo) {
		_ = f.Close()
		return nil, ErrBundle
	}
	data, err := io.ReadAll(f)
	if errors.Join(err, f.Close()) != nil || len(data) == 0 {
		return nil, ErrBundle
	}
	return data, nil
}

func manifestAbsent(dir string) bool {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return errors.Is(err, fs.ErrNotExist)
	}
	defer func() { _ = root.Close() }()
	_, err = root.Lstat("manifest.json")
	return errors.Is(err, fs.ErrNotExist)
}

func readVerifySQL(path string) (check, sqlText string, err error) {
	data, err := regularFile(path)
	if err != nil {
		return "", "", ErrBundle
	}
	sqlText = string(data)
	if strings.TrimSpace(sqlText) == "" {
		return "", "", ErrBundle
	}
	return digest(data), sqlText, nil
}

func (o Options) admit(profile Profile, files []Source) (string, []string, error) {
	var queries []string
	var check, extensionCheck string
	if o.VerifyFile != "" {
		var sqlText string
		var err error
		check, sqlText, err = readVerifySQL(o.VerifyFile)
		if err != nil {
			return "", nil, err
		}
		queries = append(queries, sqlText)
	}
	if o.Extension != "" {
		if check == "" {
			return "", nil, ErrBundle
		}
		var sqlText string
		var err error
		extensionCheck, sqlText, err = readVerifySQL(filepath.Join(o.Extension, "verify.sql"))
		if err != nil {
			return "", nil, err
		}
		queries = append(queries, sqlText)
	}
	manifestDir := filepath.Dir(o.Dir)
	r := o.Release
	if r == nil {
		if !manifestAbsent(manifestDir) {
			return "", nil, ErrBundle
		}
		return "local", queries, nil
	}
	if check == "" || !commitName.MatchString(r.Revision) || !digestName.MatchString(r.Image) || !digestName.MatchString(r.Manifest) {
		return "", nil, ErrBundle
	}
	data, err := regularFile(filepath.Join(manifestDir, "manifest.json"))
	if err != nil || digest(data) != r.Manifest {
		return "", nil, ErrBundle
	}
	var m manifest
	if json.Unmarshal(data, &m, json.RejectUnknownMembers(true)) != nil || m.Owner != o.Owner || m.Revision != r.Revision ||
		m.Image != r.Image || !slices.Equal(m.Files, files) || !m.Equal(profile) || m.Check != check || m.ExtensionCheck != extensionCheck {
		return "", nil, ErrBundle
	}
	if service, command, ok := strings.Cut(m.Target, "/"); !ok || service != o.Owner || command == "" || strings.Contains(command, "/") {
		return "", nil, ErrBundle
	}
	binary, err := executableDigest()
	if err != nil || m.Binary != binary {
		return "", nil, ErrBundle
	}
	return r.Manifest, queries, nil
}
