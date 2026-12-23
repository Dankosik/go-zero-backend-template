package otelcache_test

import (
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"example.com/backend/internal/platform/runtime/otelcache"
)

type nonComparableProvider struct {
	noop.MeterProvider
	tags []string
}

func TestCacheReusesAndRefreshesAcrossProviders(t *testing.T) {
	prev := otel.GetMeterProvider()
	t.Cleanup(func() { otel.SetMeterProvider(prev) })

	var cache otelcache.Cache[int]
	builds := 0
	build := func(metric.Meter) int {
		builds++
		return builds
	}

	first := sdkmetric.NewMeterProvider()
	defer func() {
		if err := first.Shutdown(t.Context()); err != nil {
			t.Errorf("shutdown first meter provider: %v", err)
		}
	}()
	otel.SetMeterProvider(first)
	if got := cache.Get("test.scope", build); got != 1 {
		t.Fatalf("first build = %d, want 1", got)
	}
	if got := cache.Get("test.scope", build); got != 1 {
		t.Fatalf("cached build = %d, want 1", got)
	}
	if got := cache.Get("other.scope", build); got != 2 {
		t.Fatalf("other scope build = %d, want 2", got)
	}

	second := sdkmetric.NewMeterProvider()
	defer func() {
		if err := second.Shutdown(t.Context()); err != nil {
			t.Errorf("shutdown second meter provider: %v", err)
		}
	}()
	otel.SetMeterProvider(second)
	if got := cache.Get("other.scope", build); got != 3 {
		t.Fatalf("refreshed build = %d, want 3", got)
	}

	otel.SetMeterProvider(nonComparableProvider{tags: []string{"a"}})
	if got := cache.Get("other.scope", build); got != 4 {
		t.Fatalf("non-comparable first build = %d, want 4", got)
	}
	if got := cache.Get("other.scope", build); got != 5 {
		t.Fatalf("non-comparable second build = %d, want 5", got)
	}
}
