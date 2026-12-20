package event

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func Traceparent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier["traceparent"]
}

func StartAttempt(ctx context.Context, name, parent string, retry bool) (context.Context, trace.Span) {
	tracer := otel.Tracer("messaging")
	if !validTraceparent(parent) {
		return tracer.Start(ctx, name, trace.WithNewRoot())
	}
	remote := propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": parent})
	if !retry {
		return tracer.Start(remote, name)
	}
	return tracer.Start(ctx, name, trace.WithNewRoot(), trace.WithLinks(trace.LinkFromContext(remote)))
}
