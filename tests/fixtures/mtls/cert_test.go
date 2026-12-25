package mtls_test

import (
	"os"
	"path/filepath"
	"testing"

	"example.com/backend/tests/fixtures/mtls"
)

func TestWriteCertsAndRejectEscapes(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := mtls.Write(dir, "client.test", "worker"); err != nil {
		t.Fatalf("Write valid roles failed: %v", err)
	}
	for _, name := range []string{"ca.pem", "server.pem", "server.key", "client.test.pem", "client.test.key", "worker.pem", "worker.key"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("missing generated file %s: %v", name, err)
		}
	}
	for _, bad := range []string{"../escape", "sub/role", ".", "ca", "server", ""} {
		if err := mtls.Write(t.TempDir(), bad); err == nil {
			t.Fatalf("expected invalid role %q to fail", bad)
		}
	}
	outside := t.TempDir()
	symlinkDir := t.TempDir()
	if err := os.Symlink(filepath.Join(outside, "escaped.pem"), filepath.Join(symlinkDir, "ca.pem")); err != nil {
		t.Fatal(err)
	}
	if err := mtls.Write(symlinkDir); err == nil {
		t.Fatal("expected symlink escape outside root to fail")
	}
	if _, err := os.Stat(filepath.Join(outside, "escaped.pem")); err == nil {
		t.Fatal("symlink target outside root was created")
	}
}
