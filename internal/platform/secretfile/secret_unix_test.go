//go:build unix

package secretfile_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"example.com/backend/internal/platform/secretfile"
)

func TestReadRejectsUnreadableAndFIFO(t *testing.T) {
	const canary = "SecretUnixCanary552"
	dir := t.TempDir()

	fifo := filepath.Join(dir, "secret_fifo_"+canary)
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := secretfile.Read(fifo)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, secretfile.ErrNotRegular) {
			t.Fatalf("Read(fifo) = %v, want ErrNotRegular", err)
		}
		if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), dir) {
			t.Fatalf("fifo error disclosed path: %q", err.Error())
		}
	case <-time.After(time.Second):
		t.Fatal("Read blocked on FIFO")
	}

	if os.Geteuid() != 0 {
		unreadable := filepath.Join(dir, "unreadable_"+canary)
		if err := os.WriteFile(unreadable, []byte(canary+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(unreadable, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(unreadable, 0o600) })
		got, err := secretfile.Read(unreadable)
		if got != "" || !errors.Is(err, secretfile.ErrRead) {
			t.Fatalf("Read(unreadable) = (%q, %v), want empty and ErrRead", got, err)
		}
		if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), dir) {
			t.Fatalf("unreadable error disclosed secret or path: %q", err.Error())
		}
	}
}
