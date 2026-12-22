//go:build darwin || linux

package handler_test

import (
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestDraftAccessRejectsSixBytesBeforeEOF(t *testing.T) {
	path := filepath.Join(t.TempDir(), "grant")
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
	reader, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	writer, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if _, err := writer.WriteString("allow\n"); err != nil {
		t.Fatal(err)
	}
	serve := accessRoute(t, path)
	done := make(chan int, 1)
	go func() { done <- requestDraft(t, serve, "Bearer fixture-buyer") }()
	select {
	case got := <-done:
		if got != http.StatusForbidden {
			t.Fatalf("overlong grant returned %d", got)
		}
	case <-time.After(time.Second):
		t.Fatal("draft request waited for EOF after reading six grant bytes")
	}
}
