package local

import (
	"context"

	"github.com/zeromicro/go-zero/core/logx"
)

type operationRefKey struct{}

func ValidOperationRef(ref string) bool {
	if len(ref) != 16 {
		return false
	}
	for i := range len(ref) {
		c := ref[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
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
	if !ValidOperationRef(ref) {
		return ctx
	}
	ctx = context.WithValue(ctx, operationRefKey{}, ref)
	return logx.ContextWithFields(ctx, logx.Field("op_ref", ref))
}

func OperationRef(ctx context.Context) string {
	ref, _ := ctx.Value(operationRefKey{}).(string)
	if !ValidOperationRef(ref) {
		return ""
	}
	return ref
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
