package local_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"example.com/backend/internal/platform/runtime"
)

func TestOperationContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent, cancel := context.WithCancel(t.Context())
		defer cancel()
		ctx, stop := local.OperationContext(parent, 450*time.Millisecond)
		defer stop()
		if end, ok := ctx.Deadline(); !ok || time.Until(end) != 450*time.Millisecond {
			t.Fatalf("operation deadline without parent limit = %v", end)
		}
		cancel()
		if ctx.Err() != context.Canceled {
			t.Fatal("operation outlived its caller")
		}

		short, finish := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer finish()
		ctx, done := local.OperationContext(short, 450*time.Millisecond)
		defer done()
		if end, ok := ctx.Deadline(); !ok || time.Until(end) != 250*time.Millisecond {
			t.Fatalf("operation deadline with a 300 ms parent = %v", end)
		}
	})
}
