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

func ValidDegradedReason(reason string) bool {
	switch reason {
	case "catalog_missing", "rates_missing", "partial_result", "stale_read":
		return true
	default:
		return false
	}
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
