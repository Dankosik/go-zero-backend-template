package peer

import (
	"context"
	"reflect"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
)

const scopeName = "example.com/backend/internal/platform/peer"

var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type rpcMetrics struct {
	provider       metric.MeterProvider
	serverCalls    metric.Int64Counter
	serverDuration metric.Float64Histogram
	opOutcomes     metric.Int64Counter
}

var cachedMetrics atomic.Pointer[rpcMetrics]

func sameProvider(a, b metric.MeterProvider) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	return ta == tb && ta.Comparable() && a == b
}

func instruments() *rpcMetrics {
	mp := otel.GetMeterProvider()
	if cur := cachedMetrics.Load(); cur != nil && sameProvider(cur.provider, mp) {
		return cur
	}
	meter := mp.Meter(scopeName)
	serverCalls, _ := meter.Int64Counter("rpc_server_calls_total")
	serverDuration, _ := meter.Float64Histogram("rpc_server_duration_seconds", metric.WithExplicitBucketBoundaries(durationBuckets...))
	opOutcomes, _ := meter.Int64Counter("idempotency_outcomes_total")
	next := &rpcMetrics{
		provider:       mp,
		serverCalls:    serverCalls,
		serverDuration: serverDuration,
		opOutcomes:     opOutcomes,
	}
	cachedMetrics.Store(next)
	return next
}

func extractTraceContext(ctx context.Context) context.Context {
	values := metadata.ValueFromIncomingContext(ctx, "traceparent")
	if len(values) == 0 {
		return ctx
	}
	return (propagation.TraceContext{}).Extract(ctx, propagation.MapCarrier{"traceparent": values[0]})
}

func splitFullMethod(fullMethod string) (string, string) {
	trimmed := strings.TrimPrefix(fullMethod, "/")
	svc, method, ok := strings.Cut(trimmed, "/")
	if !ok {
		return "", trimmed
	}
	return svc, method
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
