package local_test

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/logx/logtest"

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

func TestOperationRefAndFields(t *testing.T) {
	const valid = "0123456789abcdef"
	const marker = "private-marker-1"
	logs := logtest.NewCollector(t)
	ctx := local.WithOperationRef(t.Context(), valid)
	if got := local.OperationRef(ctx); got != valid {
		t.Fatalf("OperationRef = %q, want %q", got, valid)
	}
	logx.WithContext(ctx).Info("operation step")
	if !strings.Contains(logs.String(), `"op_ref":"`+valid+`"`) {
		t.Fatalf("missing op_ref in log: %s", logs.String())
	}
	logs.Reset()
	for _, invalid := range []string{"", "0123456789abcde", "0123456789abcdef0", "0123456789ABCDEF", marker} {
		ctx := local.WithOperationRef(t.Context(), invalid)
		if got := local.OperationRef(ctx); got != "" {
			t.Fatalf("accepted invalid ref %q -> %q", invalid, got)
		}
		logx.WithContext(ctx).Info("ignored step")
	}
	if strings.Contains(logs.String(), "op_ref") || strings.Contains(logs.String(), marker) {
		t.Fatalf("invalid op_ref leaked into logs: %s", logs.String())
	}
	if fields := local.OperationFields(valid, "replayed_race"); len(fields) != 2 {
		t.Fatalf("expected 2 operation fields, got %d", len(fields))
	}
	if fields := local.OperationFields(marker, marker); len(fields) != 0 {
		t.Fatalf("expected invalid fields dropped, got %d", len(fields))
	}
	for _, validReason := range []string{"partial_result", "recommendations_fallback", strings.Repeat("a", 48)} {
		if !local.ValidDegradedReason(validReason) {
			t.Fatalf("rejected valid degraded reason %q", validReason)
		}
	}
	for _, invalidReason := range []string{
		"", marker, "user_123", "a123456789abcdef", "Partial_Result",
		"partial result", "_partial", "partial_", "partial__result",
		"partial-result", "partial/result", strings.Repeat("a", 49),
	} {
		if local.ValidDegradedReason(invalidReason) {
			t.Fatalf("accepted invalid degraded reason %q", invalidReason)
		}
	}
}
