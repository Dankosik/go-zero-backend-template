package correlation_test

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/runtime/correlation"
)

const parentHeader = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01"

func BenchmarkTraceparent(b *testing.B) {
	ctx := trace.ContextWithSpanContext(b.Context(), correlation.ParseTraceparent(parentHeader))
	b.Run("inject", func(b *testing.B) {
		for b.Loop() {
			correlation.Traceparent(ctx)
		}
	})
	b.Run("extract", func(b *testing.B) {
		for b.Loop() {
			correlation.ParseTraceparent(parentHeader)
		}
	})
}

func BenchmarkRequestLog(b *testing.B) {
	logger := correlation.NewLogger(io.Discard)
	ctx := trace.ContextWithSpanContext(b.Context(), correlation.ParseTraceparent(parentHeader))
	ctx = correlation.WithOperationRef(ctx, "0123456789abcdef")
	b.Run("authentication", func(b *testing.B) {
		for b.Loop() {
			logger.LogAttrs(ctx, slog.LevelInfo, "bearer authentication", slog.String("outcome", "accepted"))
		}
	})
	b.Run("access", func(b *testing.B) {
		for b.Loop() {
			logger.LogAttrs(ctx, slog.LevelInfo, "http request",
				slog.String("method", "GET"),
				slog.String("route", "GET /orders/{id}"),
				slog.Int("status", 200),
				slog.Duration("duration", time.Millisecond),
				slog.Bool("panic", false),
				slog.Bool("write_failed", false),
			)
		}
	})
}
