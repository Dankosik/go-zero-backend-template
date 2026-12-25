//go:build unix

package recovery_test

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"example.com/backend/internal/platform/recovery"
)

func TestLoadAndApprovalRejectFIFOWithoutBlocking(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	fifo := filepath.Join(dir, "nonregular.fifo")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}

	t.Run("config", func(t *testing.T) {
		t.Parallel()
		validCfg := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(validCfg, []byte("WindowSeconds: 5\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		var valid struct {
			Window *uint32 `yaml:"WindowSeconds"`
		}
		if err := recovery.Load(validCfg, &valid); err != nil || valid.Window == nil || *valid.Window != 5 {
			t.Fatalf("valid Load = (%+v, %v), want WindowSeconds=5", valid, err)
		}
		done := make(chan error, 1)
		go func() {
			var c struct {
				Window *uint32 `yaml:"WindowSeconds"`
			}
			done <- recovery.Load(fifo, &c)
		}()
		select {
		case err := <-done:
			if !errors.Is(err, recovery.ErrConfig) {
				t.Fatalf("fifo Load got %v, want ErrConfig", err)
			}
		case <-time.After(time.Second):
			t.Fatal("Load blocked on FIFO instead of refusing non-regular file")
		}
	})

	t.Run("approval", func(t *testing.T) {
		t.Parallel()
		validApproval := filepath.Join(t.TempDir(), "approval.json")
		if err := os.WriteFile(validApproval, []byte(`{"actor":"ops-1","action":"inspect"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		actor := func(a testApproval) string { return a.Actor }
		validate := func(testApproval) error { return nil }
		if got, err := recovery.LoadApproval(validApproval, "ops-1", actor, validate); err != nil || got.Actor != "ops-1" {
			t.Fatalf("valid LoadApproval = (%+v, %v), want actor=ops-1", got, err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := recovery.LoadApproval(fifo, "ops-1", actor, validate)
			done <- err
		}()
		select {
		case err := <-done:
			if !errors.Is(err, recovery.ErrApproval) {
				t.Fatalf("fifo LoadApproval got %v, want ErrApproval", err)
			}
		case <-time.After(time.Second):
			t.Fatal("LoadApproval blocked on FIFO instead of refusing non-regular file")
		}
	})
}
