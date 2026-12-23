package web

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/runtime/otelcache"
)

const webScopeName = "example.com/backend/internal/platform/web"

type webMetrics struct {
	requests        metric.Int64Counter
	duration        metric.Float64Histogram
	accessDecisions metric.Int64Counter
	opOutcomes      metric.Int64Counter
	degraded        metric.Int64Counter
}

var cachedWebMetrics otelcache.Cache[webMetrics]

func webInstruments() webMetrics {
	return cachedWebMetrics.Get(webScopeName, func(meter metric.Meter) webMetrics {
		requests, _ := meter.Int64Counter("http_server_requests_total")
		duration, _ := meter.Float64Histogram("http_server_duration_seconds", otelcache.DurationBucketBoundaries())
		accessDecisions, _ := meter.Int64Counter("access_decisions_total")
		opOutcomes, _ := meter.Int64Counter("idempotency_outcomes_total")
		degraded, _ := meter.Int64Counter("http_degraded_responses_total")
		return webMetrics{
			requests:        requests,
			duration:        duration,
			accessDecisions: accessDecisions,
			opOutcomes:      opOutcomes,
			degraded:        degraded,
		}
	})
}

type routeInfoKey struct{}

type routeInfo struct {
	method string
	route  string
}

func recordHTTPMetrics(ctx context.Context, info routeInfo, rw *response, elapsed time.Duration) {
	m := webInstruments()
	base := []attribute.KeyValue{
		attribute.String("http.request.method", info.method),
		attribute.String("http.route", info.route),
		attribute.Int("http.response.status_code", rw.status),
	}
	m.duration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(base...))
	reqAttrs := base
	if rw.code != "" {
		reqAttrs = append(reqAttrs, attribute.String("error.type", rw.code))
	}
	m.requests.Add(ctx, 1, metric.WithAttributes(reqAttrs...))
	if rw.accessReason != "" {
		m.accessDecisions.Add(ctx, 1, metric.WithAttributes(
			attribute.String("caller_kind", rw.accessKind),
			attribute.String("access_reason", rw.accessReason),
		))
	}
	if rw.opOutcome != "" {
		m.opOutcomes.Add(ctx, 1, metric.WithAttributes(
			attribute.String("http.route", info.route),
			attribute.String("op_outcome", rw.opOutcome),
		))
	}
	if rw.degraded != "" {
		m.degraded.Add(ctx, 1, metric.WithAttributes(
			attribute.String("http.route", info.route),
			attribute.String("degraded", rw.degraded),
		))
	}
}
