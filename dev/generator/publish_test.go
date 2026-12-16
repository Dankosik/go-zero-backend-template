package main

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestPlanRejectsUnsafeOrOverlappingOutputs(t *testing.T) {
	for _, name := range []string{"", ".", "/a", "../a", "a/../b", "a/./b", "a//b", "a/", "a\\b", "C:/a", "a\x00b"} {
		if err := new(plan).add(name, nil, ""); err == nil {
			t.Errorf("accepted %q", name)
		}
	}
	var p plan
	if err := p.add("a/b", nil, ""); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a/b", "A/B", "a", "a/b/c"} {
		if err := p.add(name, nil, ""); err == nil {
			t.Errorf("accepted %q alongside a/b", name)
		}
	}
}

func TestPlanCheckAndApply(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "owned")
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(path, filepath.Join(root, "alias")); err != nil {
		t.Fatal(err)
	}
	var p plan
	if err := p.add("owned", []byte("new"), fmt.Sprintf("%x", sha256.Sum256([]byte("old")))); err != nil {
		t.Fatal(err)
	}
	if err := p.add("nested/new", []byte("created"), ""); err != nil {
		t.Fatal(err)
	}
	if err := p.apply(root, true); err == nil {
		t.Fatal("check accepted pending writes")
	}
	assertPublicationContent(t, path, "old")
	if _, err := os.Lstat(filepath.Join(root, "nested")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("check created output directory: %v", err)
	}
	if err := p.apply(root, false); err != nil {
		t.Fatal(err)
	}
	assertPublicationContent(t, path, "new")
	assertPublicationContent(t, filepath.Join(root, "alias"), "old")
	assertPublicationContent(t, filepath.Join(root, "nested/new"), "created")
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("replacement permissions: %v, %v", info, err)
	}

	var clean plan
	if err := clean.add("owned", []byte("new"), fmt.Sprintf("%x", sha256.Sum256([]byte("new")))); err != nil {
		t.Fatal(err)
	}
	for _, check := range []bool{true, false} {
		if err := clean.apply(root, check); err != nil {
			t.Fatal(err)
		}
	}
	after, err := os.Stat(path)
	if err != nil || !os.SameFile(info, after) {
		t.Fatalf("unchanged output replaced: %v, %v", after, err)
	}
}

func TestPlanPreflightsAllOutputsBeforeWriting(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "file"), []byte("local"), 0o600); err != nil {
		t.Fatal(err)
	}
	for link, target := range map[string]string{"parent": "dir", "leaf": "file", "broken": "missing"} {
		if err := os.Symlink(target, filepath.Join(root, link)); err != nil {
			t.Fatal(err)
		}
	}
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte("local")))
	for _, test := range []struct{ path, previous string }{
		{"file", ""}, {"file", fmt.Sprintf("%x", sha256.Sum256(nil))}, {"missing", hash},
		{"dir", hash}, {"file/nested", ""}, {"parent/nested", ""}, {"leaf", hash}, {"broken", ""},
	} {
		var p plan
		if err := p.add("first/file", []byte("first"), ""); err != nil {
			t.Fatal(err)
		}
		if err := p.add(test.path, []byte("local"), test.previous); err != nil {
			t.Fatal(err)
		}
		if err := p.apply(root, false); err == nil {
			t.Fatalf("accepted conflicting output %q", test.path)
		}
		if _, err := os.Lstat(filepath.Join(root, "first")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("wrote before detecting conflict at %q: %v", test.path, err)
		}
	}
	assertPublicationContent(t, filepath.Join(root, "file"), "local")
}

func TestPlanRejectsSymlinkRoot(t *testing.T) {
	link := filepath.Join(t.TempDir(), "root")
	if err := os.Symlink(t.TempDir(), link); err != nil {
		t.Fatal(err)
	}
	var p plan
	if err := p.add("output", nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := p.apply(link+"/", false); err == nil {
		t.Fatal("accepted symlink root")
	}
}

func TestPublishRollsBackOnLateCollision(t *testing.T) {
	root := t.TempDir()
	dst, err := os.OpenRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	if err := dst.WriteFile("original", []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := dst.WriteFile("late", []byte("unowned"), 0o600); err != nil {
		t.Fatal(err)
	}
	err = publish(dst, []string{"new", "new/nested"}, []plannedWrite{
		{path: "original", data: []byte("replacement"), previous: "owned", mode: 0o600},
		{path: "new/nested/created", data: []byte("new")},
		{path: "late", data: []byte("collision")},
	})
	if !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected collision, got %v", err)
	}
	assertPublicationContent(t, filepath.Join(root, "original"), "old")
	assertPublicationContent(t, filepath.Join(root, "late"), "unowned")
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 2 {
		t.Fatalf("unexpected files after rollback: %v, %v", entries, err)
	}
}

func assertPublicationContent(t *testing.T, path, want string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || string(got) != want {
		t.Fatalf("%s: got %q, %v, want %q", path, got, err, want)
	}
}
