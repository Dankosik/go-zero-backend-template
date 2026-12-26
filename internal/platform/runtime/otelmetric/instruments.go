package otelmetric

import (
	"reflect"
	"sync/atomic"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

func Bind[T any](scope string, create func(metric.Meter) (T, error)) func() (T, error) {
	type instruments struct {
		provider metric.MeterProvider
		value    T
	}
	var current atomic.Pointer[instruments]
	return func() (T, error) {
		provider := otel.GetMeterProvider()
		if cached := current.Load(); cached != nil && cached.provider == provider {
			return cached.value, nil
		}
		value, err := create(provider.Meter(scope))
		if err == nil && reflect.ValueOf(provider).Kind() == reflect.Pointer {
			current.Store(&instruments{provider: provider, value: value})
		}
		return value, err
	}
}
