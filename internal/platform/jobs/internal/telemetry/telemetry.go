package telemetry

import (
	"context"
	"log/slog"
	"time"

	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const ScopeName = "example.com/backend/internal/platform/jobs"

func RecordAttempt(ctx context.Context, job *rivertype.JobRow, start time.Time, elapsed time.Duration, outcome, reason string, exhausted bool) {
	meter := otel.GetMeterProvider().Meter(ScopeName)
	attempts, _ := meter.Int64Counter("jobs_attempts_total")
	duration, _ := meter.Float64Histogram("jobs_attempt_duration_seconds",
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
	attempts.Add(ctx, 1, metric.WithAttributeSet(attribute.NewSet(
		attribute.String("job.queue", job.Queue),
		attribute.String("job.kind", job.Kind),
		attribute.String("job.outcome", outcome),
		attribute.Bool("job.exhausted", exhausted),
	)))
	duration.Record(ctx, elapsed.Seconds(), metric.WithAttributeSet(attribute.NewSet(
		attribute.String("job.queue", job.Queue),
		attribute.String("job.kind", job.Kind),
		attribute.String("job.outcome", outcome),
	)))
	slog.LogAttrs(ctx, slog.LevelInfo, "river attempt",
		slog.Int64("job_id", job.ID),
		slog.String("queue", job.Queue),
		slog.String("kind", job.Kind),
		slog.Int("attempt", job.Attempt),
		slog.Int("max_attempts", job.MaxAttempts),
		slog.Bool("exhausted", exhausted),
		slog.String("outcome", outcome),
		slog.String("reason", reason),
		slog.Int64("overdue_ms", max(0, start.Sub(job.ScheduledAt).Milliseconds())),
		slog.Duration("duration", elapsed),
	)
}
