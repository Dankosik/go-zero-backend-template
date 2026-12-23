package peer

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"

	"example.com/backend/internal/platform/peer/internal/rpcmeta"
	"example.com/backend/internal/platform/runtime/otelcache"
)

type rpcMetrics struct {
	serverCalls    metric.Int64Counter
	serverDuration metric.Float64Histogram
	opOutcomes     metric.Int64Counter
}

var cachedMetrics otelcache.Cache[rpcMetrics]

func instruments() rpcMetrics {
	return cachedMetrics.Get(rpcmeta.ScopeName, func(meter metric.Meter) rpcMetrics {
		serverCalls, _ := meter.Int64Counter("rpc_server_calls_total")
		serverDuration, _ := meter.Float64Histogram("rpc_server_duration_seconds", otelcache.DurationBucketBoundaries())
		opOutcomes, _ := meter.Int64Counter("idempotency_outcomes_total")
		return rpcMetrics{
			serverCalls:    serverCalls,
			serverDuration: serverDuration,
			opOutcomes:     opOutcomes,
		}
	})
}

func extractTraceContext(ctx context.Context) context.Context {
	values := metadata.ValueFromIncomingContext(ctx, "traceparent")
	if len(values) == 0 {
		return ctx
	}
	return (propagation.TraceContext{}).Extract(ctx, propagation.MapCarrier{"traceparent": values[0]})
}

func recordServerMetrics(ctx context.Context, svc, method string, code codes.Code, accessReason, opOutcome string, elapsed time.Duration) {
	m := instruments()
	base := []attribute.KeyValue{
		attribute.String("rpc.service", svc),
		attribute.String("rpc.method", method),
		attribute.String("rpc.grpc.status_code", code.String()),
	}
	m.serverDuration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(base...))
	callAttrs := base
	if accessReason != "" {
		callAttrs = append(callAttrs, attribute.String("access.reason", accessReason))
	}
	m.serverCalls.Add(ctx, 1, metric.WithAttributes(callAttrs...))
	if opOutcome != "" {
		m.opOutcomes.Add(ctx, 1, metric.WithAttributes(
			attribute.String("rpc.service", svc),
			attribute.String("rpc.method", method),
			attribute.String("op_outcome", opOutcome),
		))
	}
}
