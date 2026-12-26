package correlation

import (
	"context"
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

type traceparentCarrier struct {
	parent string
}

func (c *traceparentCarrier) Get(key string) string {
	if key == "traceparent" {
		return c.parent
	}
	return ""
}

func (c *traceparentCarrier) Set(key, value string) {
	if key == "traceparent" {
		c.parent = value
	}
}

func (c *traceparentCarrier) Keys() []string {
	if c.parent == "" {
		return nil
	}
	return []string{"traceparent"}
}

func Traceparent(ctx context.Context) string {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return ""
	}
	var carrier traceparentCarrier
	propagation.TraceContext{}.Inject(ctx, &carrier)
	return carrier.parent
}

func ParseTraceparent(s string) trace.SpanContext {
	if len(s) != traceparentV0Len || !strings.HasPrefix(s, "00-") {
		return trace.SpanContext{}
	}
	return trace.SpanContextFromContext(
		(propagation.TraceContext{}).Extract(context.Background(), &traceparentCarrier{parent: s}),
	)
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
