package main

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

type plan struct {
	writes  []plannedWrite
	preview bool
}

type plannedWrite struct {
	path     string
	data     []byte
	previous string
	mode     os.FileMode
}

func (p *plan) add(name string, data []byte, previous string) error {
	path, err := filepath.Localize(name)
	if err != nil || path == "." || strings.ContainsAny(name, "\\:\x00") {
		return fmt.Errorf("invalid output path %q", name)
	}
	key := strings.ToLower(path) + string(filepath.Separator)
	for _, w := range p.writes {
		other := strings.ToLower(w.path) + string(filepath.Separator)
		if strings.HasPrefix(key, other) || strings.HasPrefix(other, key) {
			return fmt.Errorf("conflicting output paths %q and %q", w.path, path)
		}
	}
	p.writes = append(p.writes, plannedWrite{path: path, data: bytes.Clone(data), previous: previous})
	return nil
}

func (p *plan) apply(root string, check bool) error {
	if root != "" {
		root = filepath.Clean(root)
	}
	info, err := os.Lstat(root)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("expected directory at %q", root)
	}
	dst, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer dst.Close()

	var changes []plannedWrite
	dirs := make(map[string]bool)
	for _, w := range p.writes {
		changed, err := w.preflight(dst, dirs)
		if err != nil {
			return err
		}
		if changed {
			changes = append(changes, w)
		}
	}
	if p.preview {
		return previewWorker(changes)
	}
	if len(changes) == 0 {
		return nil
	}
	if check {
		return fmt.Errorf("generation would change %q", changes[0].path)
	}
	return publish(dst, slices.Sorted(maps.Keys(dirs)), changes)
}

func (w *plannedWrite) preflight(dst *os.Root, dirs map[string]bool) (bool, error) {
	dir := ""
	for part := range strings.SplitSeq(filepath.Dir(w.path), string(filepath.Separator)) {
		dir = filepath.Join(dir, part)
		info, err := dst.Lstat(dir)
		if errors.Is(err, os.ErrNotExist) {
			dirs[dir] = true
			continue
		}
		if err != nil {
			return false, err
		}
		if !info.IsDir() {
			return false, fmt.Errorf("expected directory at %q", dir)
		}
	}
	info, err := dst.Lstat(w.path)
	if w.previous == "" && errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if w.previous == "" || !info.Mode().IsRegular() {
		return false, fmt.Errorf("refusing to overwrite %q", w.path)
	}
	current, err := dst.ReadFile(w.path)
	if err != nil {
		return false, err
	}
	if digest(current) != w.previous {
		return false, fmt.Errorf("refusing to overwrite modified file %q", w.path)
	}
	w.mode = info.Mode().Perm()
	return !bytes.Equal(current, w.data), nil
}

func publish(dst *os.Root, dirs []string, changes []plannedWrite) (err error) {
	stage := ".generate-" + rand.Text()
	if err := dst.Mkdir(stage, 0o700); err != nil {
		return err
	}
	var created, published int
	defer func() {
		if err != nil {
			var rollback error
			for _, w := range slices.Backward(changes[:published]) {
				if w.previous == "" {
					rollback = errors.Join(rollback, dst.Remove(w.path))
				} else {
					rollback = errors.Join(rollback, dst.Rename(filepath.Join(stage, "old", w.path), w.path))
				}
			}
			for _, dir := range slices.Backward(dirs[:created]) {
				rollback = errors.Join(rollback, dst.Remove(dir))
			}
			if rollback != nil {
				err = errors.Join(err, fmt.Errorf("rollback failed, backups retained in %q: %w", stage, rollback))
				return
			}
		}
		err = errors.Join(err, dst.RemoveAll(stage))
	}()

	for _, dir := range dirs {
		if err := dst.Mkdir(dir, 0o755); err != nil {
			return err
		}
		created++
	}
	for i, w := range changes {
		next := filepath.Join(stage, strconv.Itoa(i))
		if err := dst.WriteFile(next, w.data, 0o644); err != nil {
			return err
		}
		if w.previous == "" {
			if err := dst.Link(next, w.path); err != nil {
				return err
			}
		} else {
			if err := dst.Chmod(next, w.mode); err != nil {
				return err
			}
			backup := filepath.Join(stage, "old", w.path)
			if err := dst.MkdirAll(filepath.Dir(backup), 0o700); err != nil {
				return err
			}
			if err := dst.Link(w.path, backup); err != nil {
				return err
			}
			if err := dst.Rename(next, w.path); err != nil {
				return err
			}
		}
		published++
	}
	return nil
}
