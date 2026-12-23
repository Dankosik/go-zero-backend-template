//go:build unix

package tlsroots_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"example.com/backend/internal/platform/tlsroots"
)

func TestLoadFileRejectsUnreadableAndFIFO(t *testing.T) {
	const canary = "tlsrootsUnixCanary772"
	dir := t.TempDir()

	fifo := filepath.Join(dir, "ca_fifo_"+canary)
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := tlsroots.LoadFile(fifo)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, tlsroots.ErrNotRegular) {
			t.Fatalf("LoadFile(fifo) = %v, want ErrNotRegular", err)
		}
		if strings.Contains(err.Error(), canary) {
			t.Fatalf("fifo error disclosed path: %q", err.Error())
		}
	case <-time.After(time.Second):
		t.Fatal("LoadFile blocked on FIFO")
	}

	if os.Geteuid() != 0 {
		_, certPEM := testCertPEM(t, 12, true)
		unreadable := filepath.Join(dir, "unreadable_"+canary)
		if err := os.WriteFile(unreadable, certPEM, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(unreadable, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(unreadable, 0o600) })
		pool, err := tlsroots.LoadFile(unreadable)
		if pool != nil || !errors.Is(err, tlsroots.ErrRead) {
			t.Fatalf("LoadFile(unreadable) = (%v, %v), want (nil, ErrRead)", pool, err)
		}
		if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), dir) {
			t.Fatalf("unreadable error disclosed path: %q", err.Error())
		}
	}
}
