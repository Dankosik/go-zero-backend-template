package correlation

import (
	"context"
	"encoding/hex"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	CallerReserve    = 50 * time.Millisecond
	traceparentV0Len = 55
)

func OperationContext(parent context.Context, maximum time.Duration) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(maximum)
	if limit, ok := parent.Deadline(); ok && limit.Add(-CallerReserve).Before(deadline) {
		deadline = limit.Add(-CallerReserve)
	}
	return context.WithDeadline(parent, deadline)
}

type operationRefKey struct{}

func ValidOperationRef(ref string) bool {
	return len(ref) == 16 && isLowerHex(ref)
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

func ParseTraceparent(s string) trace.SpanContext {
	if len(s) != traceparentV0Len || !strings.HasPrefix(s, "00-") || s[35] != '-' || s[52] != '-' ||
		!isLowerHex(s[3:35]) || !isLowerHex(s[36:52]) || !isLowerHex(s[53:55]) {
		return trace.SpanContext{}
	}
	traceID, err := trace.TraceIDFromHex(s[3:35])
	if err != nil {
		return trace.SpanContext{}
	}
	spanID, err := trace.SpanIDFromHex(s[36:52])
	if err != nil {
		return trace.SpanContext{}
	}
	var flags [1]byte
	if _, err := hex.Decode(flags[:], []byte(s[53:55])); err != nil {
		return trace.SpanContext{}
	}
	parsedFlags := trace.TraceFlags(flags[0])
	if parsedFlags&^(trace.FlagsSampled|trace.FlagsRandom) != 0 {
		return trace.SpanContext{}
	}
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: parsedFlags,
		Remote:     true,
	})
}

type Attempt struct {
	Scope  string
	Name   string
	Parent string
	Retry  bool
}

func StartAttempt(ctx context.Context, a Attempt, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	var extra []trace.SpanStartOption
	remote := ParseTraceparent(a.Parent)
	switch {
	case !remote.IsValid():
		extra = []trace.SpanStartOption{trace.WithNewRoot()}
	case a.Retry:
		extra = []trace.SpanStartOption{trace.WithNewRoot(), trace.WithLinks(trace.Link{SpanContext: remote})}
	default:
		ctx = trace.ContextWithRemoteSpanContext(ctx, remote)
	}
	return otel.Tracer(a.Scope).Start(ctx, a.Name, slices.Concat(extra, opts)...) //nolint:spancheck // caller ends returned span
}
