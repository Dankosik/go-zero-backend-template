package event

import (
	"context"

	"example.com/backend/internal/platform/runtime/correlation"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

func (m Message) StartAttempt(ctx context.Context, name string, retry bool) (context.Context, trace.Span) {
	return StartAttempt(ctx, name, single(m.Header, "traceparent"), retry)
}

func StartAttempt(ctx context.Context, name, parent string, retry bool) (context.Context, trace.Span) {
	tracer := otel.Tracer("messaging")
	remote := correlation.ParseTraceparent(parent)
	if !remote.IsValid() {
		return tracer.Start(ctx, name, trace.WithNewRoot())
	}
	if !retry {
		return tracer.Start(trace.ContextWithRemoteSpanContext(ctx, remote), name)
	}
	return tracer.Start(ctx, name, trace.WithNewRoot(), trace.WithLinks(trace.Link{SpanContext: remote}))
}
