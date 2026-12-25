//go:build unix

package regfile_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"example.com/backend/internal/platform/regfile"
)

func TestReadRejectsFIFODeviceAndUnreadableWithoutBlockingOrDisclosure(t *testing.T) {
	const canary = "RegfileUnixCanary627"
	dir := t.TempDir()

	valid := filepath.Join(dir, "valid_"+canary)
	if err := os.WriteFile(valid, []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := regfile.Read(valid, 16); err != nil || string(got) != "ok" {
		t.Fatalf("positive control Read(valid) = (%q, %v), want (\"ok\", nil)", got, err)
	}

	fifo := filepath.Join(dir, "fifo_"+canary)
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	fifoLink := filepath.Join(dir, "fifo_link_"+canary)
	if err := os.Symlink(fifo, fifoLink); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		path string
	}{
		{"fifo", fifo},
		{"symlink_to_fifo", fifoLink},
		{"char_device", "/dev/null"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() {
				_, err := regfile.Read(tc.path, 4096)
				done <- err
			}()
			select {
			case err := <-done:
				if !errors.Is(err, regfile.ErrNotRegular) {
					t.Fatalf("Read(%s) = %v, want ErrNotRegular", tc.name, err)
				}
				if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), dir) || strings.Contains(err.Error(), "/dev/null") {
					t.Fatalf("Read(%s) disclosed path: %q", tc.name, err.Error())
				}
			case <-time.After(time.Second):
				t.Fatalf("Read(%s) blocked", tc.name)
			}
		})
	}

	if os.Geteuid() != 0 {
		unreadable := filepath.Join(dir, "unreadable_"+canary)
		if err := os.WriteFile(unreadable, []byte(canary), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(unreadable, 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(unreadable, 0o600) })
		got, err := regfile.Read(unreadable, 4096)
		if got != nil || !errors.Is(err, regfile.ErrRead) {
			t.Fatalf("Read(unreadable) = (%q, %v), want (nil, ErrRead)", got, err)
		}
		if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), dir) {
			t.Fatalf("Read(unreadable) disclosed path or content: %q", err.Error())
		}
	}
}
