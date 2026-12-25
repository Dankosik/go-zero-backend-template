package rpcclient

import (
	"context"
	"regexp"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"

	"example.com/backend/internal/platform/peer/internal/rpcmeta"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/otelcache"
)

var peerNamePattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)

type clientMetrics struct {
	clientCalls    metric.Int64Counter
	clientDuration metric.Float64Histogram
}

var cachedMetrics otelcache.Cache[clientMetrics]

func instruments() clientMetrics {
	return cachedMetrics.Get(rpcmeta.ScopeName, func(meter metric.Meter) clientMetrics {
		clientCalls, _ := meter.Int64Counter("rpc_client_calls_total")
		clientDuration, _ := meter.Float64Histogram("rpc_client_duration_seconds", otelcache.DurationBucketBoundaries())
		return clientMetrics{
			clientCalls:    clientCalls,
			clientDuration: clientDuration,
		}
	})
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

func validPeerName(name string) bool {
	return peerNamePattern.MatchString(name)
}

type clientObservation struct {
	peer    string
	method  rpcmeta.Method
	code    codes.Code
	outcome string
	elapsed time.Duration
}

func rpcOutcome(code codes.Code, budgetExhausted bool) string {
	if code == codes.OK {
		return "ok"
	}
	if budgetExhausted {
		return "budget_exhausted"
	}
	switch code {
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

func recordClientMetrics(ctx context.Context, obs clientObservation) {
	m := instruments()
	m.clientCalls.Add(ctx, 1, metric.WithAttributes(
		attribute.String("rpc.peer", obs.peer),
		attribute.String("rpc.service", obs.method.Service),
		attribute.String("rpc.method", obs.method.Name),
		attribute.String("rpc.grpc.status_code", obs.code.String()),
		attribute.String("rpc.outcome", obs.outcome),
	))
	m.clientDuration.Record(ctx, obs.elapsed.Seconds(), metric.WithAttributes(
		attribute.String("rpc.peer", obs.peer),
		attribute.String("rpc.service", obs.method.Service),
		attribute.String("rpc.method", obs.method.Name),
		attribute.String("rpc.outcome", obs.outcome),
	))
}
