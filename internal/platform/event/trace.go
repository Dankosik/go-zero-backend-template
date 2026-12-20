package event

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func Traceparent(ctx context.Context) string {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return ""
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier["traceparent"]
}

func parseTraceparent(s string) trace.SpanContext {
	if len(s) != 55 || !strings.HasPrefix(s, "00-") {
		return trace.SpanContext{}
	}
	ctx := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{"traceparent": s})
	return trace.SpanContextFromContext(ctx)
}

func (m Message) StartAttempt(ctx context.Context, name string, retry bool) (context.Context, trace.Span) {
	return StartAttempt(ctx, name, single(m.Header, "traceparent"), retry)
}

func StartAttempt(ctx context.Context, name, parent string, retry bool) (context.Context, trace.Span) {
	tracer := otel.Tracer("messaging")
	remote := parseTraceparent(parent)
	if !remote.IsValid() {
		return tracer.Start(ctx, name, trace.WithNewRoot())
	}
	if !retry {
		return tracer.Start(trace.ContextWithRemoteSpanContext(ctx, remote), name)
	}
	return tracer.Start(ctx, name, trace.WithNewRoot(), trace.WithLinks(trace.Link{SpanContext: remote}))
}
