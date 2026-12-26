package jobs

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"regexp"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	jobtelemetry "example.com/backend/internal/platform/jobs/internal/telemetry"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
)

var (
	errFailed         = errors.New("job_failed")
	errPanic          = errors.New("job_panic")
	errCommitUnknown  = errors.New("job_commit_unknown")
	errTargetRejected = errors.New("job_target_rejected")
	errDBUnavailable  = errors.New("job_db_unavailable")
	errDBTimeout      = errors.New("job_db_timeout")
)

type attemptOutcome string

const (
	outcomeSuccess     attemptOutcome = "success"
	outcomeFailed      attemptOutcome = "failed"
	outcomePanic       attemptOutcome = "panic"
	outcomeCancelled   attemptOutcome = "cancelled"
	outcomeSnoozed     attemptOutcome = "snoozed"
	outcomeInterrupted attemptOutcome = "interrupted"
)

type attemptResult struct {
	outcome attemptOutcome
	reason  string
	err     error
}

// ReasonError provides a low-cardinality token safe for River errors, logs, and telemetry.
type ReasonError interface {
	error
	// JobReason returns a token of 1 to 64 ASCII characters. The first must be
	// a lowercase letter or digit. Later characters may also be underscores or
	// hyphens. Invalid tokens fall back to the attempt classifier's normal rules.
	JobReason() string
}

type safeTokenError string

func (e safeTokenError) Error() string { return string(e) }

var reasonPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

func attemptMiddleware() rivertype.Plugin {
	return river.WorkerMiddlewareFunc(func(ctx context.Context, job *rivertype.JobRow, next func(context.Context) error) (err error) {
		start := time.Now()
		var meta struct {
			Traceparent string `json:"traceparent"`
			OpRef       string `json:"op_ref"`
		}
		if len(job.Metadata) > 0 {
			_ = json.Unmarshal(job.Metadata, &meta)
		}
		if correlation.ValidOperationRef(meta.OpRef) {
			ctx = correlation.WithOperationRef(ctx, meta.OpRef)
		}
		spanCtx, span := startJobSpan(ctx, job, meta.Traceparent, correlation.OperationRef(ctx))
		defer func() {
			result := attemptResult{outcome: outcomeSuccess}
			if recover() != nil {
				slog.ErrorContext(spanCtx, "river job panic",
					slog.Int64("job_id", job.ID),
					slog.String("queue", job.Queue),
					slog.String("kind", job.Kind),
				)
				result = attemptWithError(outcomePanic, errPanic)
			} else if err != nil {
				result = classifyFailure(spanCtx, err)
			}
			err = result.err
			exhausted := job.MaxAttempts > 0 && job.Attempt >= job.MaxAttempts && (result.outcome == outcomeFailed || result.outcome == outcomePanic)
			span.SetAttributes(
				attribute.String("job.outcome", string(result.outcome)),
				attribute.String("job.reason", result.reason),
				attribute.Bool("job.exhausted", exhausted),
			)
			if err != nil {
				span.SetStatus(otelcodes.Error, result.reason)
			}
			span.End()
			jobtelemetry.RecordAttempt(spanCtx, job, start, time.Since(start), string(result.outcome), result.reason, exhausted)
		}()
		return next(spanCtx)
	})
}

func startJobSpan(ctx context.Context, job *rivertype.JobRow, parent, opRef string) (context.Context, trace.Span) {
	attrs := []attribute.KeyValue{
		attribute.Int64("job.id", job.ID),
		attribute.String("job.queue", job.Queue),
		attribute.String("job.kind", job.Kind),
		attribute.Int("job.attempt", job.Attempt),
		attribute.Int("job.max_attempts", job.MaxAttempts),
	}
	if opRef != "" {
		attrs = append(attrs, attribute.String("operation.ref", opRef))
	}
	delayed := !job.CreatedAt.IsZero() && job.ScheduledAt.After(job.CreatedAt.Add(time.Second))
	return correlation.StartAttempt(ctx, correlation.Attempt{
		Scope:  jobtelemetry.ScopeName,
		Name:   "river.attempt",
		Parent: parent,
		Retry:  job.Attempt > 1 || delayed,
	}, trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attrs...))
}

func safeReason(err error) error {
	if re, ok := errors.AsType[ReasonError](err); ok && !isNilValue(re) {
		if code := re.JobReason(); reasonPattern.MatchString(code) {
			return safeTokenError(code)
		}
	}
	return nil
}

func classifyFailure(ctx context.Context, err error) attemptResult {
	remoteCancel := errors.Is(context.Cause(ctx), rivertype.ErrJobCancelledRemotely)
	if snooze, ok := errors.AsType[*river.JobSnoozeError](err); ok && snooze != nil {
		if remoteCancel {
			return cancelledAttempt(errFailed)
		}
		if snooze.Duration >= 0 {
			return attemptResult{outcome: outcomeSnoozed, reason: "job_snoozed", err: river.JobSnooze(snooze.Duration)}
		}
		return attemptWithError(outcomeFailed, errFailed)
	}
	if cancel, ok := errors.AsType[*river.JobCancelError](err); ok && cancel != nil {
		return cancelledAttempt(cmp.Or(safeReason(cancel.Unwrap()), errFailed))
	}
	reason := safeReason(err)
	if remoteCancel {
		return cancelledAttempt(cmp.Or(reason, errFailed))
	}
	if reason != nil {
		return attemptWithError(outcomeFailed, reason)
	}
	if errors.Is(err, postgres.ErrCommitUnknown) {
		return attemptWithError(outcomeFailed, errCommitUnknown)
	}
	if errors.Is(err, postgres.ErrTarget) {
		return attemptWithError(outcomeFailed, errTargetRejected)
	}
	if ctx.Err() == context.Canceled && errors.Is(err, context.Canceled) {
		return attemptWithError(outcomeInterrupted, context.Canceled)
	}
	switch kind, _ := postgres.Classify(context.WithoutCancel(ctx), err); kind {
	case postgres.Unavailable:
		return attemptWithError(outcomeFailed, errDBUnavailable)
	case postgres.Timeout:
		return attemptWithError(outcomeFailed, errDBTimeout)
	default:
		return attemptWithError(outcomeFailed, errFailed)
	}
}

func attemptWithError(outcome attemptOutcome, err error) attemptResult {
	return attemptResult{outcome: outcome, reason: err.Error(), err: err}
}

func cancelledAttempt(err error) attemptResult {
	return attemptResult{outcome: outcomeCancelled, reason: err.Error(), err: river.JobCancel(err)}
}
