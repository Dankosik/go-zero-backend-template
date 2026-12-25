package local_test

import (
	"bytes"
	"strings"
	"testing"

	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/correlation"
)

func TestOperationRefAndFields(t *testing.T) {
	const valid = "0123456789abcdef"
	const marker = "private-marker-1"
	var logs bytes.Buffer
	logger := local.NewLogger(&logs)
	ctx := local.WithOperationRef(t.Context(), valid)
	if got := correlation.OperationRef(ctx); got != valid {
		t.Fatalf("OperationRef = %q, want %q", got, valid)
	}
	logger.InfoContext(ctx, "operation step")
	if !strings.Contains(logs.String(), `"op_ref":"`+valid+`"`) {
		t.Fatalf("missing op_ref in log: %s", logs.String())
	}
	logs.Reset()
	for _, invalid := range []string{"", "0123456789abcde", "0123456789abcdef0", "0123456789ABCDEF", marker} {
		ctx := local.WithOperationRef(t.Context(), invalid)
		if got := correlation.OperationRef(ctx); got != "" {
			t.Fatalf("accepted invalid ref %q -> %q", invalid, got)
		}
		logger.InfoContext(ctx, "ignored step")
	}
	if strings.Contains(logs.String(), "op_ref") || strings.Contains(logs.String(), marker) {
		t.Fatalf("invalid op_ref leaked into logs: %s", logs.String())
	}
	if !local.ValidOperationOutcome(local.OutcomeReplayedRace) || local.ValidOperationOutcome(local.OperationOutcome(marker)) {
		t.Fatal("operation outcome validation failed")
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
