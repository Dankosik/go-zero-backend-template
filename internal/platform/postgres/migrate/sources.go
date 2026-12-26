package migrate

import (
	"cmp"
	"crypto/sha256"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

var fileName = regexp.MustCompile(`^([0-9]{5})_[a-z][a-z0-9_]*\.sql$`)

// Input pairs a migration filesystem with its optional postcondition query.
// FS contains versioned SQL files at its root or inside a single migrations/
// directory at its root. VerifySQL supplies the postcondition query separately.
type Input struct {
	FS        fs.FS
	VerifySQL string
}

func (o Options) collectSources() ([]source, error) {
	all, err := readSourcesFS(o.Base.FS)
	if err != nil {
		return nil, fmt.Errorf("migration input Base: %w", err)
	}
	for i, extra := range o.Extra {
		more, err := readSourcesFS(extra.FS)
		if err != nil {
			return nil, fmt.Errorf("migration input Extra[%d]: %w", i, err)
		}
		all = append(all, more...)
	}
	slices.SortFunc(all, func(a, b source) int { return cmp.Compare(a.Version, b.Version) })
	for i := 1; i < len(all); i++ {
		if all[i-1].Version == all[i].Version {
			return nil, fmt.Errorf("duplicate version %05d across inputs (%s and %s): %w", all[i].Version, all[i-1].Name, all[i].Name, ErrSources)
		}
	}
	if o.River != nil && !slices.ContainsFunc(all, func(s source) bool {
		return strings.HasSuffix(s.Name, "_river.sql")
	}) {
		return nil, fmt.Errorf("missing *_river.sql migration for River: %w", ErrSources)
	}
	return all, nil
}

func readSourcesFS(fsys fs.FS) ([]source, error) {
	if fsys == nil {
		return nil, fmt.Errorf("missing migration filesystem: %w", ErrSources)
	}
	dirFS, err := unwrapMigrationsDir(fsys)
	if err != nil {
		return nil, fmt.Errorf("open migration directory: %w", ErrSources)
	}
	entries, err := fs.ReadDir(dirFS, ".")
	if err != nil {
		return nil, fmt.Errorf("read migration directory: %w", ErrSources)
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("no migration files: %w", ErrSources)
	}
	sources := make([]source, 0, len(entries))
	var previous int64
	for _, entry := range entries {
		name := entry.Name()
		match := fileName.FindStringSubmatch(name)
		if entry.IsDir() || match == nil {
			return nil, fmt.Errorf("invalid migration entry, expected a file named 00001_example.sql: %w", ErrSources)
		}
		version, err := strconv.ParseInt(match[1], 10, 64)
		if err != nil || version == 0 {
			return nil, fmt.Errorf("invalid version %s: %w", match[1], ErrSources)
		}
		if version == previous {
			return nil, fmt.Errorf("duplicate version %s: %w", match[1], ErrSources)
		}
		if version < previous {
			return nil, fmt.Errorf("out-of-order version %s: %w", match[1], ErrSources)
		}
		data, err := fs.ReadFile(dirFS, name)
		if err != nil {
			return nil, fmt.Errorf("read migration file %s: %w", name, ErrSources)
		}
		if len(data) == 0 {
			return nil, fmt.Errorf("empty migration file %s: %w", name, ErrSources)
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
