package migrate

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

var fileName = regexp.MustCompile(`^([0-9]{5})_[a-z][a-z0-9_]*\.sql$`)

// Input pairs a migration filesystem with its optional postcondition query.
type Input struct {
	FS        fs.FS
	VerifySQL string
}

func (o Options) collectSources() ([]source, error) {
	all, err := readSourcesFS(o.Base.FS)
	if err != nil {
		return nil, err
	}
	for _, extra := range o.Extra {
		more, err := readSourcesFS(extra.FS)
		if err != nil {
			return nil, err
		}
		all = append(all, more...)
	}
	slices.SortFunc(all, func(a, b source) int { return cmp.Compare(a.Version, b.Version) })
	for i := 1; i < len(all); i++ {
		if all[i-1].Version == all[i].Version {
			return nil, ErrSources
		}
	}
	if o.River != nil && !slices.ContainsFunc(all, func(s source) bool {
		return strings.HasSuffix(s.Name, "_river.sql")
	}) {
		return nil, ErrSources
	}
	return all, nil
}

func readSourcesFS(fsys fs.FS) ([]source, error) {
	if fsys == nil {
		return nil, ErrSources
	}
	dirFS, err := unwrapMigrationsDir(fsys)
	if err != nil {
		return nil, ErrSources
	}
	entries, err := fs.ReadDir(dirFS, ".")
	if err != nil || len(entries) == 0 {
		return nil, ErrSources
	}
	sources := make([]source, 0, len(entries))
	var previous int64
	for _, entry := range entries {
		name := entry.Name()
		match := fileName.FindStringSubmatch(name)
		if entry.IsDir() || match == nil {
			return nil, ErrSources
		}
		version, err := strconv.ParseInt(match[1], 10, 64)
		if err != nil || version <= previous {
			return nil, ErrSources
		}
		data, err := fs.ReadFile(dirFS, name)
		if err != nil || len(data) == 0 {
			return nil, ErrSources
		}
		sources = append(sources, source{
			Version: version,
			Name:    name,
			SHA256:  fmt.Sprintf("sha256:%x", sha256.Sum256(data)),
			Data:    data,
		})
		previous = version
	}
	return sources, nil
}

func unwrapMigrationsDir(fsys fs.FS) (fs.FS, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, err
	}
	if len(entries) == 1 && entries[0].IsDir() && entries[0].Name() == "migrations" {
		return fs.Sub(fsys, "migrations")
	}
	return fsys, nil
}

type source struct {
	Version int64
	Name    string
	SHA256  string
	Data    []byte
}

type sourceFS []source

func (f sourceFS) Glob(pattern string) ([]string, error) {
	var matches []string
	for _, s := range f {
		ok, err := path.Match(pattern, s.Name)
		if err != nil {
			return nil, err
		}
		if ok {
			matches = append(matches, s.Name)
		}
	}
	return matches, nil
}

func (f sourceFS) Open(name string) (fs.File, error) {
	if !fs.ValidPath(name) {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrInvalid}
	}
	for _, s := range f {
		if s.Name == name {
			return &sourceFile{Reader: bytes.NewReader(s.Data), name: s.Name}, nil
		}
	}
	return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
}

type sourceFile struct {
	*bytes.Reader
	name string
}

func (f *sourceFile) Stat() (fs.FileInfo, error) { return f, nil }
func (*sourceFile) Close() error                 { return nil }
func (f *sourceFile) Name() string               { return f.name }
func (*sourceFile) Mode() fs.FileMode            { return 0o444 }
func (*sourceFile) ModTime() time.Time           { return time.Time{} }
func (*sourceFile) IsDir() bool                  { return false }
func (*sourceFile) Sys() any                     { return nil }
