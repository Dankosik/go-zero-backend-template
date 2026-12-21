//go:build smoke || foundation || messaging

package probe

import (
	"context"
	"errors"
	"net"
	"syscall"
	"testing"
	"time"
)

func WaitClosed(t *testing.T, addr string, timeout time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	dialer := net.Dialer{Timeout: 100 * time.Millisecond}
	for {
		conn, err := dialer.DialContext(ctx, "tcp", addr)
		switch {
		case errors.Is(err, syscall.ECONNREFUSED):
			return
		case err == nil:
			_ = conn.Close()
		case !errors.Is(err, syscall.ECONNRESET):
			t.Fatalf("check listener shutdown: %v", err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("listener did not refuse connections within %s", timeout)
		case <-time.After(10 * time.Millisecond):
		}
	}
}
