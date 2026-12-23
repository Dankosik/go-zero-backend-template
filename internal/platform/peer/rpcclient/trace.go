package rpcclient

import (
	"context"
	"reflect"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/runtime/correlation"
)

const scopeName = "example.com/backend/internal/platform/peer"

var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type clientMetrics struct {
	provider       metric.MeterProvider
	clientCalls    metric.Int64Counter
	clientDuration metric.Float64Histogram
}

var cachedMetrics atomic.Pointer[clientMetrics]

func sameProvider(a, b metric.MeterProvider) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	return ta == tb && ta.Comparable() && a == b
}

func instruments() *clientMetrics {
	mp := otel.GetMeterProvider()
	if cur := cachedMetrics.Load(); cur != nil && sameProvider(cur.provider, mp) {
		return cur
	}
	meter := mp.Meter(scopeName)
	clientCalls, _ := meter.Int64Counter("rpc_client_calls_total")
	clientDuration, _ := meter.Float64Histogram("rpc_client_duration_seconds", metric.WithExplicitBucketBoundaries(durationBuckets...))
	next := &clientMetrics{
		provider:       mp,
		clientCalls:    clientCalls,
		clientDuration: clientDuration,
	}
	cachedMetrics.Store(next)
	return next
}

func injectTraceContext(ctx context.Context) context.Context {
	value := correlation.Traceparent(ctx)
	out, ok := metadata.FromOutgoingContext(ctx)
	if !ok {
		if value == "" {
			return ctx
		}
		out = metadata.MD{}
	}
	out.Delete("tracestate")
	out.Delete("baggage")
	if value == "" {
		out.Delete("traceparent")
	} else {
		out.Set("traceparent", value)
	}
	return metadata.NewOutgoingContext(ctx, out)
}

func splitFullMethod(fullMethod string) (string, string) {
	trimmed := strings.TrimPrefix(fullMethod, "/")
	svc, method, ok := strings.Cut(trimmed, "/")
	if !ok {
		return "", trimmed
	}
	return svc, method
}

func validPeerName(name string) bool {
	if name == "" || len(name) > 32 {
		return false
	}
	if name[0] < 'a' || name[0] > 'z' {
		return false
	}
	for i := 1; i < len(name); i++ {
		c := name[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

func rpcOutcome(err error, budgetExhausted bool) string {
	if err == nil {
		return "ok"
	}
	if budgetExhausted {
		return "budget_exhausted"
	}
	switch status.Code(err) {
	case codes.DeadlineExceeded:
		return "timeout"
	case codes.Unavailable:
		return "unavailable"
	case codes.PermissionDenied, codes.Unauthenticated:
		return "denied"
	case codes.Canceled:
		return "canceled"
	case codes.ResourceExhausted:
		return "overloaded"
	default:
		return "failed"
	}
}

func recordClientMetrics(ctx context.Context, peerName, svc, method string, code codes.Code, outcome string, elapsed time.Duration) {
	m := instruments()
	m.clientCalls.Add(ctx, 1, metric.WithAttributes(
		attribute.String("rpc.peer", peerName),
		attribute.String("rpc.service", svc),
		attribute.String("rpc.method", method),
		attribute.String("rpc.grpc.status_code", code.String()),
		attribute.String("rpc.outcome", outcome),
	))
	m.clientDuration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(
		attribute.String("rpc.peer", peerName),
		attribute.String("rpc.service", svc),
		attribute.String("rpc.method", method),
		attribute.String("rpc.outcome", outcome),
	))
}
