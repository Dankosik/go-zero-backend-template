package local

import (
	"context"

	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/runtime/correlation"
)

type OperationOutcome string

const (
	OutcomeCreated      OperationOutcome = "created"
	OutcomeReplayed     OperationOutcome = "replayed"
	OutcomeReplayedRace OperationOutcome = "replayed_race"
	OutcomeMismatch     OperationOutcome = "mismatch"
	OutcomeDenied       OperationOutcome = "denied"
	OutcomeUnknown      OperationOutcome = "unknown"
	OutcomeInProgress   OperationOutcome = "in_progress"
	OutcomeAborted      OperationOutcome = "aborted"
	OutcomeFailed       OperationOutcome = "failed"
	OutcomeTimeout      OperationOutcome = "timeout"
	OutcomeUnavailable  OperationOutcome = "unavailable"
	OutcomeCanceled     OperationOutcome = "canceled"
)

func ValidOperationRef(ref string) bool {
	return correlation.ValidOperationRef(ref)
}

func ValidOperationOutcome(outcome OperationOutcome) bool {
	switch outcome {
	case OutcomeCreated, OutcomeReplayed, OutcomeReplayedRace, OutcomeMismatch, OutcomeDenied,
		OutcomeUnknown, OutcomeInProgress, OutcomeAborted, OutcomeFailed, OutcomeTimeout, OutcomeUnavailable, OutcomeCanceled:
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

func Traceparent(ctx context.Context) string {
	return correlation.Traceparent(ctx)
}

func ParseTraceparent(s string) trace.SpanContext {
	return correlation.ParseTraceparent(s)
}
