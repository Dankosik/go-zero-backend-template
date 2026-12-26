package secretfile_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/internal/platform/secretfile"
)

func TestReadAcceptsSingleLineSecretsAndPreservesSpaces(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string, mode os.FileMode) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), mode); err != nil {
			t.Fatal(err)
		}
		return p
	}

	const spaced = " \tliteral+%?&secret=value\t "
	long := strings.Repeat("a", 64<<10) + "z"
	regular := write("regular", spaced+"\r\n", 0o600)
	link := filepath.Join(dir, "symlink")
	if err := os.Symlink(regular, link); err != nil {
		t.Fatal(err)
	}
	groupReadable := write("readable", "api-key-value\n", 0o644)
	if err := os.Chmod(groupReadable, 0o644); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(groupReadable); err != nil || info.Mode().Perm()&0o044 != 0o044 {
		t.Fatalf("chmod 0644 did not persist: info=%v err=%v", info, err)
	}

	for _, tc := range []struct {
		name string
		path string
		want string
	}{
		{"no_newline", write("plain", spaced, 0o600), spaced},
		{"single_lf", write("lf", spaced+"\n", 0o600), spaced},
		{"single_crlf", regular, spaced},
		{"symlink_to_regular", link, spaced},
		{"non_approval_file_mode", groupReadable, "api-key-value"},
		{"long_line", write("long", long+"\r\n", 0o600), long},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := secretfile.Read(tc.path)
			if err != nil {
				t.Fatalf("Read(%s) = %v", tc.name, err)
			}
			if got != tc.want {
				t.Fatalf("Read(%s) = %q, want %q", tc.name, got, tc.want)
			}
		})
	}
}

func TestReadReportsSecretSizeLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "oversized-secret")
	if err := os.WriteFile(path, make([]byte, (1<<20)+1), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := secretfile.Read(path)
	if got != "" || !errors.Is(err, secretfile.ErrRead) || !strings.Contains(err.Error(), "exceeds 1048576 bytes") || strings.Contains(err.Error(), path) {
		t.Fatalf("expected a redacted size limit and no secret, got %d bytes and %v", len(got), err)
	}
}

func TestReadRejectsInvalidFilesAndContentsWithoutDisclosure(t *testing.T) {
	const canary = "SecretCanaryValue441"
	dir := t.TempDir()
	write := func(name, content string) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}

	dirLink := filepath.Join(dir, "dir_link_"+canary)
	if err := os.Symlink(dir, dirLink); err != nil {
		t.Fatal(err)
	}
	dangling := filepath.Join(dir, "dangling_"+canary)
	if err := os.Symlink(filepath.Join(dir, "absent_"+canary), dangling); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		path string
		want error
	}{
		{"empty_path", "", secretfile.ErrRead},
		{"missing", filepath.Join(dir, "missing_"+canary), secretfile.ErrRead},
		{"dangling_symlink", dangling, secretfile.ErrRead},
		{"directory", dir, secretfile.ErrNotRegular},
		{"symlink_to_dir", dirLink, secretfile.ErrNotRegular},
		{"empty_file", write("empty_"+canary, ""), secretfile.ErrInvalid},
		{"only_lf", write("only_lf_"+canary, "\n"), secretfile.ErrInvalid},
		{"only_crlf", write("only_crlf_"+canary, "\r\n"), secretfile.ErrInvalid},
		{"spaces_only", write("spaces_"+canary, " \t\r\n"), secretfile.ErrInvalid},
		{"double_lf", write("double_lf_"+canary, canary+"\n\n"), secretfile.ErrInvalid},
		{"double_crlf", write("double_crlf_"+canary, canary+"\r\n\r\n"), secretfile.ErrInvalid},
		{"bare_trailing_cr", write("bare_cr_"+canary, canary+"\r"), secretfile.ErrInvalid},
		{"double_cr_lf", write("double_cr_lf_"+canary, canary+"\r\r\n"), secretfile.ErrInvalid},
		{"internal_lf", write("internal_lf_"+canary, canary+"\nsecond"), secretfile.ErrInvalid},
		{"internal_cr", write("internal_cr_"+canary, canary+"\rsecond"), secretfile.ErrInvalid},
		{"nul_byte", write("nul_"+canary, canary+"\x00tail"), secretfile.ErrInvalid},
		{"late_nul", write("long_"+canary, strings.Repeat("x", 64<<10)+"\x00"+canary), secretfile.ErrInvalid},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := secretfile.Read(tc.path)
			if got != "" || !errors.Is(err, tc.want) {
				t.Fatalf("Read(%s) = (%q, %v), want (%q, %v)", tc.name, got, err, "", tc.want)
			}
			if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), dir) {
				t.Fatalf("Read(%s) disclosed secret or path: %q", tc.name, err.Error())
			}
		})
	}
}
