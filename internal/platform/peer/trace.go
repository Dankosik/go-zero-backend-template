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

type serverObservation struct {
	method       rpcmeta.Method
	code         codes.Code
	elapsed      time.Duration
	callerKind   string
	accessReason string
	opRef        string
	opOutcome    string
}

func recordServerMetrics(ctx context.Context, obs serverObservation) {
	m := instruments()
	base := []attribute.KeyValue{
		attribute.String("rpc.service", obs.method.Service),
		attribute.String("rpc.method", obs.method.Name),
		attribute.String("rpc.grpc.status_code", obs.code.String()),
	}
	m.serverDuration.Record(ctx, obs.elapsed.Seconds(), metric.WithAttributes(base...))
	callAttrs := base
	if obs.accessReason != "" {
		callAttrs = append(callAttrs, attribute.String("access.reason", obs.accessReason))
	}
	m.serverCalls.Add(ctx, 1, metric.WithAttributes(callAttrs...))
	if obs.opOutcome != "" {
		m.opOutcomes.Add(ctx, 1, metric.WithAttributes(
			attribute.String("rpc.service", obs.method.Service),
			attribute.String("rpc.method", obs.method.Name),
			attribute.String("op_outcome", obs.opOutcome),
		))
	}
}
