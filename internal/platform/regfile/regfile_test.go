package regfile_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/internal/platform/regfile"
)

func TestReadAcceptsRegularFilesAndSymlinks(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}

	payload := []byte(" \tliteral+\x00binary\r\n")
	regular := write("regular file.dat", payload)
	empty := write("empty.dat", nil)
	exact := write("exact.dat", bytes.Repeat([]byte("a"), 32))
	link := filepath.Join(dir, "symlink.dat")
	if err := os.Symlink(regular, link); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name     string
		path     string
		maxBytes int64
		want     []byte
	}{
		{"regular", regular, 1024, payload},
		{"empty", empty, 1, nil},
		{"exact_limit", exact, 32, bytes.Repeat([]byte("a"), 32)},
		{"symlink_to_regular", link, 1024, payload},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := regfile.Read(tc.path, tc.maxBytes)
			if err != nil {
				t.Fatalf("Read(%s) = %v", tc.name, err)
			}
			if !bytes.Equal(got, tc.want) {
				t.Fatalf("Read(%s) = %q, want %q", tc.name, got, tc.want)
			}
		})
	}
}

func TestReadRejectsInvalidInputsAndFilesWithoutDisclosure(t *testing.T) {
	const canary = "RegfileCanaryValue814"
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}

	valid := write("valid_"+canary, []byte("ok"))
	if got, err := regfile.Read(valid, 2); err != nil || string(got) != "ok" {
		t.Fatalf("positive control Read(valid) = (%q, %v), want (\"ok\", nil)", got, err)
	}

	dirLink := filepath.Join(dir, "dir_link_"+canary)
	if err := os.Symlink(dir, dirLink); err != nil {
		t.Fatal(err)
	}
	dangling := filepath.Join(dir, "dangling_"+canary)
	if err := os.Symlink(filepath.Join(dir, "absent_"+canary), dangling); err != nil {
		t.Fatal(err)
	}
	oversizeOne := write("over_one_"+canary, bytes.Repeat([]byte("x"), 33))
	oversizeLarge := write("over_large_"+canary, bytes.Repeat([]byte("y"), 4096))

	for _, tc := range []struct {
		name     string
		path     string
		maxBytes int64
		want     error
	}{
		{"empty_path", "", 1024, regfile.ErrRead},
		{"zero_limit", valid, 0, regfile.ErrRead},
		{"negative_limit", valid, -1, regfile.ErrRead},
		{"missing", filepath.Join(dir, "missing_"+canary), 1024, regfile.ErrRead},
		{"dangling_symlink", dangling, 1024, regfile.ErrRead},
		{"directory", dir, 1024, regfile.ErrNotRegular},
		{"symlink_to_dir", dirLink, 1024, regfile.ErrNotRegular},
		{"oversize_by_one", oversizeOne, 32, regfile.ErrTooLarge},
		{"oversize_large", oversizeLarge, 64, regfile.ErrTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := regfile.Read(tc.path, tc.maxBytes)
			if got != nil || !errors.Is(err, tc.want) {
				t.Fatalf("Read(%s) = (%q, %v), want (nil, %v)", tc.name, got, err, tc.want)
			}
			if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), dir) {
				t.Fatalf("Read(%s) disclosed path or canary: %q", tc.name, err.Error())
			}
		})
	}
}
