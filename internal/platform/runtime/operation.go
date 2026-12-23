package local

import (
	"context"

	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/runtime/correlation"
)

func ValidOperationRef(ref string) bool {
	return correlation.ValidOperationRef(ref)
}

func ValidOperationOutcome(outcome string) bool {
	switch outcome {
	case "created", "replayed", "replayed_race", "mismatch", "denied",
		"unknown", "in_progress", "aborted", "failed", "timeout", "unavailable", "canceled":
		return true
	default:
		return false
	}
}

const maxDegradedReasonLen = 48

func ValidDegradedReason(reason string) bool {
	if reason == "" || len(reason) > maxDegradedReasonLen {
		return false
	}
	prevUnderscore := true
	for i := range len(reason) {
		c := reason[i]
		if c == '_' {
			if prevUnderscore {
				return false
			}
			prevUnderscore = true
			continue
		}
		if c < 'a' || c > 'z' {
			return false
		}
		prevUnderscore = false
	}
	return !prevUnderscore
}

func WithOperationRef(ctx context.Context, ref string) context.Context {
	if !correlation.ValidOperationRef(ref) {
		return ctx
	}
	ctx = correlation.WithOperationRef(ctx, ref)
	return logx.ContextWithFields(ctx, logx.Field("op_ref", ref))
}

func OperationRef(ctx context.Context) string {
	return correlation.OperationRef(ctx)
}

func OperationFields(ref, outcome string) []logx.LogField {
	var fields []logx.LogField
	if ValidOperationRef(ref) {
		fields = append(fields, logx.Field("op_ref", ref))
	}
	if ValidOperationOutcome(outcome) {
		fields = append(fields, logx.Field("op_outcome", outcome))
	}
	return fields
}

func Traceparent(ctx context.Context) string {
	return correlation.Traceparent(ctx)
}

func ParseTraceparent(s string) trace.SpanContext {
	return correlation.ParseTraceparent(s)
}
