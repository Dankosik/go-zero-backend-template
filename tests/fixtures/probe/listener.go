package probe

import (
	"context"
	"errors"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
)

func WaitClosed(t *testing.T, addr string, timeout time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	dialer := net.Dialer{Timeout: 100 * time.Millisecond}
	stillOpen := errors.New("listener still accepting")
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		conn, err := dialer.DialContext(ctx, "tcp", addr)
		switch {
		case errors.Is(err, syscall.ECONNREFUSED):
			return struct{}{}, nil
		case err == nil:
			_ = conn.Close()
			return struct{}{}, stillOpen
		case errors.Is(err, syscall.ECONNRESET):
			return struct{}{}, stillOpen
		case ctx.Err() == nil && isNetTimeout(err):
			return struct{}{}, stillOpen
		default:
			return struct{}{}, backoff.Permanent(err)
		}
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		if ctx.Err() != nil {
			t.Fatalf("listener did not refuse connections within %s", timeout)
		}
		t.Fatalf("check listener shutdown: %v", err)
	}
}

func isNetTimeout(err error) bool {
	ne, ok := errors.AsType[net.Error](err)
	return ok && ne.Timeout()
}
