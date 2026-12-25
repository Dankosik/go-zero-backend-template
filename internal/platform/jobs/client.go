// Package jobs runs River background workers with startup safety checks,
// bounded shutdown, panic/error redaction, and OpenTelemetry instrumentation.
package jobs

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"maps"
	"reflect"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/jobs/enqueue"
	jobtelemetry "example.com/backend/internal/platform/jobs/internal/telemetry"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/worker"
)

var (
	// ErrConfig reports invalid worker CLI flags or YAML configuration.
	ErrConfig = enqueue.ErrConfig
	// ErrRegistry reports invalid worker or queue registration.
	ErrRegistry = enqueue.ErrRegistry
	// ErrUnknownKind reports retained app.river_job rows whose kind is unregistered.
	ErrUnknownKind = errors.New("job_kind_unregistered")
	// ErrDrainTimeout reports that in-flight River jobs exceeded the shutdown drain budget.
	ErrDrainTimeout = worker.ErrDrainTimeout
	// ErrAccess reports missing database privileges required by a River worker.
	ErrAccess = enqueue.ErrAccess

	errStartup        = errors.New("job_startup_failed")
	errFailed         = errors.New("job_failed")
	errPanic          = errors.New("job_panic")
	errCommitUnknown  = errors.New("job_commit_unknown")
	errTargetRejected = errors.New("job_target_rejected")
	errDBUnavailable  = errors.New("job_db_unavailable")
	errDBTimeout      = errors.New("job_db_timeout")
)

// StartupReason maps worker startup and shutdown errors to a safe low-cardinality reason token.
func StartupReason(err error) string {
	switch {
	case errors.Is(err, ErrConfig):
		return ErrConfig.Error()
	case errors.Is(err, ErrRegistry):
		return ErrRegistry.Error()
	case errors.Is(err, ErrUnknownKind):
		return "job_kind_unregistered, restore a worker with compatible job decoders before retrying"
	case errors.Is(err, ErrAccess):
		return ErrAccess.Error()
	case errors.Is(err, ErrDrainTimeout):
		return ErrDrainTimeout.Error()
	case errors.Is(err, context.Canceled):
		return "startup_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout"
	default:
		return errStartup.Error()
	}
}

const (
	retainIndefinitely time.Duration = -1
	softStopTimeout                  = time.Second
	drainTimeout                     = 3 * time.Second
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

// ReasonError provides a low-cardinality token safe for River errors, logs, and telemetry.
type ReasonError interface {
	error
	JobReason() string
}

type safeTokenError string

func (e safeTokenError) Error() string { return string(e) }

var reasonPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

// Registry collects River workers, queues, and maintenance-only job kinds before Run.
type Registry struct {
	add      []func(*river.Workers) error
	queues   map[string]river.QueueConfig
	kinds    []string
	checks   []func() error
	invalid  bool
	softStop time.Duration
	drain    time.Duration
}

// NewRegistry returns an empty job Registry.
func NewRegistry() *Registry {
	return &Registry{queues: make(map[string]river.QueueConfig)}
}

// SetStopBudget overrides the default soft-stop and drain timeouts for Run.
func (r *Registry) SetStopBudget(softStop, drain time.Duration) {
	if r == nil {
		return
	}
	r.softStop = softStop
	r.drain = drain
}

// Register binds worker to queue with maxWorkers concurrency.
func Register[T river.JobArgs](r *Registry, queue string, maxWorkers int, w river.Worker[T]) {
	if r == nil {
		return
	}
	if r.queues == nil {
		r.queues = make(map[string]river.QueueConfig)
	}
	if old, ok := r.queues[queue]; ok && old.MaxWorkers != maxWorkers {
		r.invalid = true
		return
	}
	registerKind(r, w)
	if isNilValue(w) {
		r.invalid = true
	} else if v, ok := w.(interface{ ValidateWorker() error }); ok {
		r.checks = append(r.checks, v.ValidateWorker)
	}
	r.queues[queue] = river.QueueConfig{MaxWorkers: maxWorkers}
}

// RegisterMaintenance registers job kind T for startup recognition and leader
// maintenance without polling a queue to execute it.
func RegisterMaintenance[T river.JobArgs](r *Registry) {
	if r == nil {
		return
	}
	registerKind(r, river.WorkFunc(func(context.Context, *river.Job[T]) error {
		return ErrRegistry
	}))
}

func registerKind[T river.JobArgs](r *Registry, w river.Worker[T]) {
	var args T
	r.kinds = append(r.kinds, args.Kind())
	if aliases, ok := any(args).(river.JobArgsWithKindAliases); ok {
		r.kinds = append(r.kinds, aliases.KindAliases()...)
	}
	if _, ok := any(args).(river.JobArgsWithHooks); ok {
		r.invalid = true
	}
	if _, ok := any(args).(river.JobArgsWithPlugins); ok {
		r.invalid = true
	}
	r.add = append(r.add, func(workers *river.Workers) error {
		return river.AddWorkerSafely(workers, w)
	})
}

func isNilValue(val any) bool {
	if val == nil {
		return true
	}
	v := reflect.ValueOf(val)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

// CheckWorkerAccess verifies that pool holds all privileges required by a River worker.
func CheckWorkerAccess(ctx context.Context, pool *pgxpool.Pool) error {
	var allowed bool
	err := pool.QueryRow(ctx, `SELECT has_table_privilege('app.river_job', 'SELECT')
		AND (SELECT bool_and(has_column_privilege('app.river_job', col, 'UPDATE'))
			FROM unnest(ARRAY['state','attempt','attempted_at','attempted_by',
				'errors','finalized_at','metadata','scheduled_at']) AS col)
		AND has_table_privilege('app.river_queue', 'SELECT')
		AND has_table_privilege('app.river_queue', 'INSERT')
		AND has_column_privilege('app.river_queue', 'updated_at', 'UPDATE')
		AND has_table_privilege('app.river_leader', 'SELECT')
		AND (SELECT bool_and(has_column_privilege('app.river_leader', col, 'INSERT'))
			FROM unnest(ARRAY['leader_id','elected_at','expires_at']) AS col)
		AND has_column_privilege('app.river_leader', 'expires_at', 'UPDATE')
		AND has_table_privilege('app.river_leader', 'DELETE')
		AND has_function_privilege('app.river_job_state_in_bitmask(bit, app.river_job_state)', 'EXECUTE')`).Scan(&allowed)
	if err != nil {
		return err
	}
	if !allowed {
		return ErrAccess
	}
	return nil
}

// Run validates r, verifies no retained job kinds are unregistered, starts a River
// client on pool, and waits for cancellation and bounded drain.
func Run(ctx context.Context, pool *pgxpool.Pool, r *Registry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r == nil || r.invalid || len(r.queues) == 0 {
		return ErrRegistry
	}
	softStop, drain := softStopTimeout, drainTimeout
	if r.softStop != 0 || r.drain != 0 {
		if r.softStop <= 0 || r.drain <= r.softStop {
			return ErrRegistry
		}
		softStop, drain = r.softStop, r.drain
	}
	workers := river.NewWorkers()
	for _, add := range r.add {
		if err := add(workers); err != nil {
			return ErrRegistry
		}
	}
	for _, check := range r.checks {
		if check() != nil {
			return ErrRegistry
		}
	}
	client, err := river.NewClient(riverpgxv5.New(pool), &river.Config{
		Schema:                      "app",
		Logger:                      slog.New(slog.DiscardHandler),
		MaxAttempts:                 enqueue.MaxAttempts,
		JobTimeout:                  10 * time.Second,
		RescueStuckJobsAfter:        time.Minute,
		SoftStopTimeout:             softStop,
		CancelledJobRetentionPeriod: retainIndefinitely,
		DiscardedJobRetentionPeriod: retainIndefinitely,
		CompletedJobRetentionPeriod: 7 * 24 * time.Hour,
		ReindexerIndexNames:         []string{},
		FetchOnlyKnownKinds:         true,
		Workers:                     workers,
		Queues:                      maps.Clone(r.queues),
		Plugins:                     []rivertype.Plugin{enqueue.TracePlugin(), attemptMiddleware()},
	})
	if err != nil {
		return ErrRegistry
	}
	var unknown bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (
		SELECT FROM app.river_job WHERE kind <> ALL($1::text[])
	)`, r.kinds).Scan(&unknown); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return errStartup
	}
	if unknown {
		return ErrUnknownKind
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := client.Start(ctx); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return errStartup
	}
	var stopErr error
	if startErr := ctx.Err(); startErr != nil {
		stopErr = startErr
	} else {
		select {
		case <-client.Stopped():
			return nil
		case <-ctx.Done():
		}
	}
	timer := time.NewTimer(drain)
	defer timer.Stop()
	select {
	case <-client.Stopped():
		return stopErr
	case <-timer.C:
		return ErrDrainTimeout
	}
}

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
			outcome := outcomeSuccess
			if recover() != nil {
				slog.ErrorContext(spanCtx, "river job panic",
					slog.Int64("job_id", job.ID),
					slog.String("queue", job.Queue),
					slog.String("kind", job.Kind),
				)
				outcome, err = outcomePanic, errPanic
			} else if err != nil {
				outcome, err = classifyFailure(spanCtx, err)
			}
			reason := attemptReason(err)
			exhausted := job.MaxAttempts > 0 && job.Attempt >= job.MaxAttempts && (outcome == outcomeFailed || outcome == outcomePanic)
			span.SetAttributes(
				attribute.String("job.outcome", string(outcome)),
				attribute.String("job.reason", reason),
				attribute.Bool("job.exhausted", exhausted),
			)
			if err != nil {
				span.SetStatus(otelcodes.Error, reason)
			}
			span.End()
			jobtelemetry.RecordAttempt(spanCtx, job, start, time.Since(start), string(outcome), reason, exhausted)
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

func classifyFailure(ctx context.Context, err error) (attemptOutcome, error) {
	remoteCancel := errors.Is(context.Cause(ctx), rivertype.ErrJobCancelledRemotely)
	if snooze, ok := errors.AsType[*river.JobSnoozeError](err); ok && snooze != nil {
		if remoteCancel {
			return outcomeCancelled, river.JobCancel(errFailed)
		}
		if snooze.Duration >= 0 {
			return outcomeSnoozed, river.JobSnooze(snooze.Duration)
		}
		return outcomeFailed, errFailed
	}
	if cancel, ok := errors.AsType[*river.JobCancelError](err); ok && cancel != nil {
		if reason := safeReason(cancel.Unwrap()); reason != nil {
			return outcomeCancelled, river.JobCancel(reason)
		}
		return outcomeCancelled, river.JobCancel(errFailed)
	}
	if reason := safeReason(err); reason != nil {
		if remoteCancel {
			return outcomeCancelled, river.JobCancel(reason)
		}
		return outcomeFailed, reason
	}
	if remoteCancel {
		return outcomeCancelled, river.JobCancel(errFailed)
	}
	if errors.Is(err, postgres.ErrCommitUnknown) {
		return outcomeFailed, errCommitUnknown
	}
	if errors.Is(err, postgres.ErrTarget) {
		return outcomeFailed, errTargetRejected
	}
	if ctx.Err() == context.Canceled && errors.Is(err, context.Canceled) {
		return outcomeInterrupted, context.Canceled
	}
	switch kind, _ := postgres.Classify(context.WithoutCancel(ctx), err); kind {
	case postgres.Target:
		return outcomeFailed, errTargetRejected
	case postgres.Unavailable:
		return outcomeFailed, errDBUnavailable
	case postgres.Timeout:
		return outcomeFailed, errDBTimeout
	default:
		return outcomeFailed, errFailed
	}
}

func attemptReason(err error) string {
	if cancelled, ok := errors.AsType[*river.JobCancelError](err); ok {
		return cancelled.Unwrap().Error()
	}
	if _, ok := errors.AsType[*river.JobSnoozeError](err); ok {
		return "job_snoozed"
	}
	if err != nil {
		return err.Error()
	}
	return ""
}
