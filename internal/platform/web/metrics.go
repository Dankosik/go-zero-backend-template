package web

import (
	"context"
	"net/http"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const webScopeName = "example.com/backend/internal/platform/web"

var httpDurationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type webMetrics struct {
	provider        metric.MeterProvider
	requests        metric.Int64Counter
	duration        metric.Float64Histogram
	accessDecisions metric.Int64Counter
	opOutcomes      metric.Int64Counter
	degraded        metric.Int64Counter
}

var cachedWebMetrics atomic.Pointer[webMetrics]

func webInstruments() *webMetrics {
	mp := otel.GetMeterProvider()
	if cur := cachedWebMetrics.Load(); cur != nil && cur.provider == mp {
		return cur
	}
	meter := mp.Meter(webScopeName)
	requests, _ := meter.Int64Counter("http_server_requests_total")
	duration, _ := meter.Float64Histogram("http_server_duration_seconds", metric.WithExplicitBucketBoundaries(httpDurationBuckets...))
	accessDecisions, _ := meter.Int64Counter("access_decisions_total")
	opOutcomes, _ := meter.Int64Counter("idempotency_outcomes_total")
	degraded, _ := meter.Int64Counter("http_degraded_responses_total")
	next := &webMetrics{
		provider:        mp,
		requests:        requests,
		duration:        duration,
		accessDecisions: accessDecisions,
		opOutcomes:      opOutcomes,
		degraded:        degraded,
	}
	cachedWebMetrics.Store(next)
	return next
}

type routeInfoKey struct{}

type routeInfo struct {
	method string
	route  string
}

type traceparentHeader http.Header

func (h traceparentHeader) Get(key string) string {
	if http.CanonicalHeaderKey(key) != "Traceparent" {
		return ""
	}
	return http.Header(h).Get("Traceparent")
}

func (h traceparentHeader) Set(key, value string) {
	if http.CanonicalHeaderKey(key) != "Traceparent" || value == "" {
		return
	}
	http.Header(h).Set("Traceparent", value)
}

func (h traceparentHeader) Keys() []string {
	return []string{"Traceparent"}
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
