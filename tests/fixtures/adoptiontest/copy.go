package adoptiontest

import (
	"io/fs"
	"os"
	"strings"
	"testing"
)

func CopyTreeSkip(t *testing.T, src, dst string, skipDirs map[string]bool) {
	t.Helper()
	fsys := os.DirFS(src)
	if len(skipDirs) > 0 {
		fsys = filteredFS{fsys: fsys, skipDirs: skipDirs}
	}
	if err := os.CopyFS(dst, fsys); err != nil {
		t.Fatal(err)
	}
}

func CopyTreeSkipTests(t *testing.T, src, dst string, skipDirs map[string]bool) {
	t.Helper()
	fsys := filteredFS{fsys: os.DirFS(src), skipDirs: skipDirs, skipTests: true}
	if err := os.CopyFS(dst, fsys); err != nil {
		t.Fatal(err)
	}
}

type filteredFS struct {
	fsys      fs.FS
	skipDirs  map[string]bool
	skipTests bool
}

func (f filteredFS) Open(name string) (fs.File, error) {
	if f.isSkipped(name) {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}
	return f.fsys.Open(name)
}

func (f filteredFS) Stat(name string) (fs.FileInfo, error) {
	if f.isSkipped(name) {
		return nil, &fs.PathError{Op: "stat", Path: name, Err: fs.ErrNotExist}
	}
	return fs.Stat(f.fsys, name)
}

func (f filteredFS) Lstat(name string) (fs.FileInfo, error) {
	if f.isSkipped(name) {
		return nil, &fs.PathError{Op: "lstat", Path: name, Err: fs.ErrNotExist}
	}
	return fs.Lstat(f.fsys, name)
}

func (f filteredFS) ReadLink(name string) (string, error) {
	if f.isSkipped(name) {
		return "", &fs.PathError{Op: "readlink", Path: name, Err: fs.ErrNotExist}
	}
	return fs.ReadLink(f.fsys, name)
}

func (f filteredFS) ReadDir(name string) ([]fs.DirEntry, error) {
	if f.isSkipped(name) {
		return nil, &fs.PathError{Op: "readdir", Path: name, Err: fs.ErrNotExist}
	}
	entries, err := fs.ReadDir(f.fsys, name)
	if err != nil {
		return nil, err
	}
	filtered := make([]fs.DirEntry, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() && f.skipDirs[entry.Name()] {
			continue
		}
		if f.skipTests && !entry.IsDir() && strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		filtered = append(filtered, entry)
	}
	return filtered, nil
}

func (f filteredFS) isSkipped(name string) bool {
	if name == "." {
		return false
	}
	var last string
	hasPrev := false
	for part := range strings.SplitSeq(name, "/") {
		if hasPrev && f.skipDirs[last] {
			return true
		}
		last = part
		hasPrev = true
	}
	if f.skipDirs[last] {
		if info, err := fs.Lstat(f.fsys, name); err == nil && info.IsDir() {
			return true
		}
	}
	if f.skipTests && strings.HasSuffix(last, "_test.go") {
		if info, err := fs.Lstat(f.fsys, name); err == nil && !info.IsDir() {
			return true
		}
	}
	return false
}
