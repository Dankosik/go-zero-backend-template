package correlation

import (
	"context"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const CallerReserve = 50 * time.Millisecond

func OperationContext(parent context.Context, maximum time.Duration) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(maximum)
	if limit, ok := parent.Deadline(); ok && limit.Add(-CallerReserve).Before(deadline) {
		deadline = limit.Add(-CallerReserve)
	}
	return context.WithDeadline(parent, deadline)
}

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

func WithOperationRef(ctx context.Context, ref string) context.Context {
	if !ValidOperationRef(ref) {
		return ctx
	}
	return context.WithValue(ctx, operationRefKey{}, ref)
}

func OperationRef(ctx context.Context) string {
	ref, _ := ctx.Value(operationRefKey{}).(string)
	if !ValidOperationRef(ref) {
		return ""
	}
	return ref
}

func Traceparent(ctx context.Context) string {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return ""
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier["traceparent"]
}

func isLowerHex(s string) bool {
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func ParseTraceparent(s string) trace.SpanContext {
	if len(s) != 55 || s[0] != '0' || s[1] != '0' || s[2] != '-' || s[35] != '-' || s[52] != '-' {
		return trace.SpanContext{}
	}
	if !isLowerHex(s[3:35]) || !isLowerHex(s[36:52]) || !isLowerHex(s[53:55]) {
		return trace.SpanContext{}
	}
	tid, err := trace.TraceIDFromHex(s[3:35])
	if err != nil {
		return trace.SpanContext{}
	}
	sid, err := trace.SpanIDFromHex(s[36:52])
	if err != nil {
		return trace.SpanContext{}
	}
	flags, err := strconv.ParseUint(s[53:55], 16, 8)
	if err != nil || flags > 3 {
		return trace.SpanContext{}
	}
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: trace.TraceFlags(flags) & (trace.FlagsSampled | trace.FlagsRandom),
		Remote:     true,
	})
}
