package otelmetric_test

import (
	"errors"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/runtime/otelmetric"
	"example.com/backend/internal/platform/runtime/oteltest"
)

type valueProvider struct {
	metric.MeterProvider
	labels []string
}

func TestBindRetriesRegistrationAndFollowsProvider(t *testing.T) {
	first := oteltest.RecordMetrics(t)
	failure := errors.New("registration failed")
	reject := true
	counter := otelmetric.Bind("test", func(m metric.Meter) (metric.Int64Counter, error) {
		if reject {
			reject = false
			return nil, failure
		}
		return m.Int64Counter("events")
	})
	if _, err := counter(); !errors.Is(err, failure) {
		t.Fatalf("first registration = %v", err)
	}
	add := func(n int64) {
		t.Helper()
		c, err := counter()
		if err != nil {
			t.Fatal(err)
		}
		c.Add(t.Context(), n)
	}
	add(1)
	second := oteltest.RecordMetrics(t)
	otel.SetMeterProvider(valueProvider{MeterProvider: otel.GetMeterProvider(), labels: []string{"worker"}})
	add(2)
	add(3)
	a := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, first), "events")
	b := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, second), "events")
	if len(a) != 1 || a[0].Value != 1 || len(b) != 1 || b[0].Value != 5 {
		t.Fatalf("measurements crossed providers: first=%v second=%v", a, b)
	}
}
