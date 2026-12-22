package correlation

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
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
	if len(s) != 55 || !strings.HasPrefix(s, "00-") {
		return trace.SpanContext{}
	}
	ctx := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{"traceparent": s})
	return trace.SpanContextFromContext(ctx)
}
