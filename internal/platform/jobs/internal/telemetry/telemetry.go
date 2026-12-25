package telemetry

import (
	"context"
	"time"

	"github.com/riverqueue/river/rivertype"
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"example.com/backend/internal/platform/runtime/otelcache"
)

const ScopeName = "example.com/backend/internal/platform/jobs"

type jobMetrics struct {
	attempts metric.Int64Counter
	duration metric.Float64Histogram
}

var cachedJobMetrics otelcache.Cache[jobMetrics]

func jobInstruments() jobMetrics {
	return cachedJobMetrics.Get(ScopeName, func(meter metric.Meter) jobMetrics {
		attempts, _ := meter.Int64Counter("jobs_attempts_total")
		duration, _ := meter.Float64Histogram("jobs_attempt_duration_seconds", otelcache.DurationBucketBoundaries())
		return jobMetrics{attempts: attempts, duration: duration}
	})
}

func RecordAttempt(ctx context.Context, job *rivertype.JobRow, start time.Time, elapsed time.Duration, outcome, reason string, exhausted bool) {
	m := jobInstruments()
	m.attempts.Add(ctx, 1, metric.WithAttributes(
		attribute.String("job.queue", job.Queue),
		attribute.String("job.kind", job.Kind),
		attribute.String("job.outcome", outcome),
		attribute.Bool("job.exhausted", exhausted),
	))
	m.duration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(
		attribute.String("job.queue", job.Queue),
		attribute.String("job.kind", job.Kind),
		attribute.String("job.outcome", outcome),
	))
	logx.WithContext(ctx).WithDuration(elapsed).Infow("river attempt",
		logx.Field("job_id", job.ID),
		logx.Field("queue", job.Queue), logx.Field("kind", job.Kind),
		logx.Field("attempt", job.Attempt), logx.Field("max_attempts", job.MaxAttempts),
		logx.Field("exhausted", exhausted),
		logx.Field("outcome", outcome), logx.Field("reason", reason),
		logx.Field("overdue_ms", max(0, start.Sub(job.ScheduledAt).Milliseconds())))
}
