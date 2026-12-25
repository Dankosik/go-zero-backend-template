package correlation

import (
	"context"
	"encoding/hex"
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

func ParseTraceparent(s string) trace.SpanContext {
	rest, ok := strings.CutPrefix(s, "00-")
	if !ok || len(s) != traceparentV0Len || strings.ToLower(s) != s {
		return trace.SpanContext{}
	}
	traceHex, rest, ok := strings.Cut(rest, "-")
	if !ok {
		return trace.SpanContext{}
	}
	spanHex, flagsHex, ok := strings.Cut(rest, "-")
	if !ok || len(flagsHex) != 2 {
		return trace.SpanContext{}
	}
	traceID, err := trace.TraceIDFromHex(traceHex)
	if err != nil {
		return trace.SpanContext{}
	}
	spanID, err := trace.SpanIDFromHex(spanHex)
	if err != nil {
		return trace.SpanContext{}
	}
	var flags [1]byte
	if _, err := hex.Decode(flags[:], []byte(flagsHex)); err != nil {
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
	tracer := otel.Tracer(a.Scope)
	remote := ParseTraceparent(a.Parent)
	if !remote.IsValid() {
		startOpts := make([]trace.SpanStartOption, 0, len(opts)+1)
		startOpts = append(startOpts, trace.WithNewRoot())
		startOpts = append(startOpts, opts...)
		return tracer.Start(ctx, a.Name, startOpts...) //nolint:spancheck // caller ends returned span
	}
	if !a.Retry {
		return tracer.Start(trace.ContextWithRemoteSpanContext(ctx, remote), a.Name, opts...) //nolint:spancheck // caller ends returned span
	}
	startOpts := make([]trace.SpanStartOption, 0, len(opts)+2)
	startOpts = append(startOpts, trace.WithNewRoot(), trace.WithLinks(trace.Link{SpanContext: remote}))
	startOpts = append(startOpts, opts...)
	return tracer.Start(ctx, a.Name, startOpts...) //nolint:spancheck // caller ends returned span
}
