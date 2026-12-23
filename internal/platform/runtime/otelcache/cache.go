package otelcache

import (
	"reflect"
	"sync/atomic"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

type entry[T any] struct {
	provider metric.MeterProvider
	scope    string
	value    T
}

type Cache[T any] struct {
	current atomic.Pointer[entry[T]]
}

func (c *Cache[T]) Get(scope string, build func(metric.Meter) T) T {
	mp := otel.GetMeterProvider()
	if cur := c.current.Load(); cur != nil && cur.scope == scope && sameProvider(cur.provider, mp) {
		return cur.value
	}
	next := &entry[T]{
		provider: mp,
		scope:    scope,
		value:    build(mp.Meter(scope)),
	}
	c.current.Store(next)
	return next.value
}

func DurationBucketBoundaries() metric.HistogramOption {
	return metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)
}

func sameProvider(a, b metric.MeterProvider) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	return ta == tb && ta.Comparable() && a == b
}
