package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

const jobScopeName = "example.com/backend/internal/platform/jobs"

var (
	ErrConfig                     = enqueue.ErrConfig
	ErrRegistry                   = enqueue.ErrRegistry
	ErrUnknownKind                = errors.New("job_kind_unregistered")
	ErrDrainTimeout               = errors.New("job_drain_timeout")
	ErrAccess                     = enqueue.ErrAccess
	ErrNotAuthorized              = errors.New("publication_not_authorized")
	ErrBrokerUnavailable          = errors.New("publication_unavailable")
	ErrRejected                   = errors.New("publication_rejected")
	ErrUnconfirmed                = errors.New("publication_unconfirmed")
	ErrMailRejected               = enqueue.ErrMailRejected
	ErrMailAuthOrDomain           = enqueue.ErrMailAuthOrDomain
	ErrMailRateLimited            = enqueue.ErrMailRateLimited
	ErrMailUnavailable            = enqueue.ErrMailUnavailable
	ErrMailUnconfirmed            = enqueue.ErrMailUnconfirmed
	ErrMailInvalidReply           = enqueue.ErrMailInvalidReply
	ErrMailConcurrent             = enqueue.ErrMailConcurrent
	ErrMailConflict               = enqueue.ErrMailConflict
	ErrMailRenderFailed           = enqueue.ErrMailRenderFailed
	ErrMailReconciliationRequired = enqueue.ErrMailReconciliationRequired
	ErrMailRevokedAfterUncertain  = enqueue.ErrMailRevokedAfterUncertain
	ErrMailRecipientMissing       = enqueue.ErrMailRecipientMissing
	ErrMailSourceUnavailable      = enqueue.ErrMailSourceUnavailable
	errStartup                    = errors.New("job_startup_failed")
	errFailed                     = errors.New("job_failed")
	errPanic                      = errors.New("job_panic")
	errCommitUnknown              = errors.New("job_commit_unknown")
	errTargetRejected             = errors.New("job_target_rejected")
	errDBUnavailable              = errors.New("job_db_unavailable")
	errDBTimeout                  = errors.New("job_db_timeout")
)

type jobMetrics struct {
	provider metric.MeterProvider
	attempts metric.Int64Counter
	duration metric.Float64Histogram
}

var cachedJobMetrics atomic.Pointer[jobMetrics]

func jobInstruments() *jobMetrics {
	mp := otel.GetMeterProvider()
	if cur := cachedJobMetrics.Load(); cur != nil && cur.provider == mp {
		return cur
	}
	meter := mp.Meter(jobScopeName)
	attempts, _ := meter.Int64Counter("jobs_attempts_total")
	duration, _ := meter.Float64Histogram("jobs_attempt_duration_seconds",
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
	next := &jobMetrics{provider: mp, attempts: attempts, duration: duration}
	cachedJobMetrics.Store(next)
	return next
}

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
	retainIndefinitely   time.Duration = -1
	inheritClientTimeout time.Duration = 0
	softStopTimeout                    = time.Second
	drainTimeout                       = 3 * time.Second
)

func config() *river.Config {
	return &river.Config{
		Schema:                      "app",
		Logger:                      slog.New(slog.DiscardHandler),
		MaxAttempts:                 enqueue.MaxAttempts,
		JobTimeout:                  10 * time.Second,
		RescueStuckJobsAfter:        time.Minute,
		SoftStopTimeout:             softStopTimeout,
		CancelledJobRetentionPeriod: retainIndefinitely,
		DiscardedJobRetentionPeriod: retainIndefinitely,
		CompletedJobRetentionPeriod: 7 * 24 * time.Hour,
		ReindexerIndexNames:         []string{},
	}
}

type Registry struct {
	seen     map[string]struct{}
	add      []func(*river.Workers, *admission)
	queues   map[string]river.QueueConfig
	kinds    []string
	checks   []func() error
	softStop time.Duration
	drain    time.Duration
}

func NewRegistry() *Registry {
	return &Registry{
		seen:   make(map[string]struct{}),
		queues: make(map[string]river.QueueConfig),
	}
}

func (r *Registry) SetStopBudget(softStop, drain time.Duration) {
	r.softStop = softStop
	r.drain = drain
}

type attemptStateKey struct{}

type attemptState struct {
	workCalls     int
	workCompleted bool
	workPanicked  bool
	workErr       error
	nextCompleted bool
	nextPanicked  bool
	nextErr       error
	mwPanicked    bool
	mwErr         error
	duplicateNext bool
}

func (s *attemptState) guardNext(next func(context.Context) error) func(context.Context) error {
	called := false
	return func(ctx context.Context) error {
		if called {
			s.duplicateNext = true
			return errFailed
		}
		called = true
		return next(ctx)
	}
}

type boundedWorker[T river.JobArgs] struct {
	river.Worker[T]
	admission *admission
}

func (boundedWorker[T]) Timeout(*river.Job[T]) time.Duration { return inheritClientTimeout }

func (boundedWorker[T]) NextRetry(*river.Job[T]) time.Time { return time.Time{} }

func (w boundedWorker[T]) Middleware(*rivertype.JobRow) []rivertype.WorkerMiddleware {
	return []rivertype.WorkerMiddleware{
		&attemptMiddleware{
			admission: w.admission,
			workerMW:  w.Worker.Middleware,
		},
	}
}

func (w boundedWorker[T]) Work(ctx context.Context, job *river.Job[T]) (err error) {
	state, _ := ctx.Value(attemptStateKey{}).(*attemptState)
	if state == nil {
		return w.Worker.Work(ctx, job)
	}
	if state.workCalls > 0 {
		state.duplicateNext = true
		return errFailed
	}
	state.workCalls++
	panicked := true
	defer func() {
		if panicked {
			state.workPanicked = true
			return
		}
		if err == nil {
			state.workCompleted = true
		} else {
			state.workErr = err
		}
	}()
	err = w.Worker.Work(ctx, job)
	panicked = false
	return err
}

func Register[T river.JobArgs](r *Registry, queue string, maxWorkers int, worker river.Worker[T]) {
	if r.queues == nil {
		r.queues = make(map[string]river.QueueConfig)
	}
	if old, ok := r.queues[queue]; ok && old.MaxWorkers != maxWorkers {
		panic(ErrRegistry)
	}
	registerKind(r, worker)
	if isNilWorker(worker) {
		r.checks = append(r.checks, func() error { return ErrRegistry })
	} else if v, ok := worker.(interface{ ValidateWorker() error }); ok {
		r.checks = append(r.checks, v.ValidateWorker)
	}
	r.queues[queue] = river.QueueConfig{MaxWorkers: maxWorkers}
}

func RegisterMaintenance[T river.JobArgs](r *Registry) {
	registerKind(r, river.WorkFunc(func(context.Context, *river.Job[T]) error {
		return ErrRegistry
	}))
}

func registerKind[T river.JobArgs](r *Registry, worker river.Worker[T]) {
	if r.seen == nil {
		r.seen = make(map[string]struct{})
	}
	var args T
	kinds := []string{args.Kind()}
	if aliases, ok := any(args).(river.JobArgsWithKindAliases); ok {
		kinds = append(kinds, aliases.KindAliases()...)
	}
	batch := make(map[string]struct{}, len(kinds))
	for _, kind := range kinds {
		if _, dup := r.seen[kind]; dup {
			panic(ErrRegistry)
		}
		if _, dup := batch[kind]; dup {
			panic(ErrRegistry)
		}
		batch[kind] = struct{}{}
	}
	for _, kind := range kinds {
		r.seen[kind] = struct{}{}
	}
	r.kinds = append(r.kinds, kinds...)
	if _, ok := any(args).(river.JobArgsWithHooks); ok {
		r.checks = append(r.checks, func() error { return ErrRegistry })
	}
	if _, ok := any(args).(river.JobArgsWithPlugins); ok {
		r.checks = append(r.checks, func() error { return ErrRegistry })
	}
	r.add = append(r.add, func(workers *river.Workers, adm *admission) {
		river.AddWorker(workers, boundedWorker[T]{Worker: worker, admission: adm})
	})
}

func isNilWorker(worker any) bool {
	if worker == nil {
		return true
	}
	v := reflect.ValueOf(worker)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func Run(ctx context.Context, pool *pgxpool.Pool, r *Registry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r == nil || len(r.queues) == 0 {
		return ErrRegistry
	}
	for _, check := range r.checks {
		if check() != nil {
			return ErrRegistry
		}
	}
	softStop, drain := softStopTimeout, drainTimeout
	if r.softStop != 0 || r.drain != 0 {
		if r.softStop <= 0 || r.drain <= r.softStop {
			return ErrRegistry
		}
		softStop, drain = r.softStop, r.drain
	}
	adm := &admission{parent: ctx, stopWait: softStop + (drain-softStop)/2}
	workers := river.NewWorkers()
	for _, add := range r.add {
		add(workers, adm)
	}
	cfg := config()
	cfg.SoftStopTimeout = softStop
	cfg.Workers, cfg.Queues = workers, maps.Clone(r.queues)
	cfg.FetchOnlyKnownKinds = true
	client, err := river.NewClient(riverpgxv5.New(pool), cfg)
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
	if startErr := ctx.Err(); startErr != nil {
		timer := time.NewTimer(drain)
		defer timer.Stop()
		select {
		case <-client.Stopped():
			return startErr
		case <-timer.C:
			return ErrDrainTimeout
		}
	}
	select {
	case <-client.Stopped():
		return nil
	case <-ctx.Done():
	}
	timer := time.NewTimer(drain)
	defer timer.Stop()
	select {
	case <-client.Stopped():
		return nil
	case <-timer.C:
		return ErrDrainTimeout
	}
}

type attemptMiddleware struct {
	river.MiddlewareDefaults
	admission *admission
	workerMW  func(*rivertype.JobRow) []rivertype.WorkerMiddleware
}

func (m *attemptMiddleware) Work(ctx context.Context, job *rivertype.JobRow, next func(context.Context) error) error {
	return m.admission.work(ctx, job, m.workerMW, next)
}

type admission struct {
	parent   context.Context //nolint:containedctx // worker lifecycle context checked on job admission
	stopWait time.Duration
}

func (a admission) work(
	ctx context.Context,
	job *rivertype.JobRow,
	workerMW func(*rivertype.JobRow) []rivertype.WorkerMiddleware,
	next func(context.Context) error,
) (err error) {
	if a.parent.Err() != nil {
		wait := a.stopWait
		if wait <= 0 {
			wait = drainTimeout - softStopTimeout
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return errFailed
		}
	}
	start := time.Now()
	var meta struct {
		Traceparent string `json:"traceparent"`
		OpRef       string `json:"op_ref"`
	}
	if len(job.Metadata) > 0 {
		_ = json.Unmarshal(job.Metadata, &meta)
	}
	if local.ValidOperationRef(meta.OpRef) {
		ctx = local.WithOperationRef(ctx, meta.OpRef)
	}
	spanCtx, span := startJobSpan(ctx, job, meta.Traceparent, local.OperationRef(ctx))
	state := &attemptState{}
	attemptCtx := context.WithValue(spanCtx, attemptStateKey{}, state)
	defer func() {
		panicked := recover() != nil
		var outcome string
		outcome, err = reconcileAttempt(spanCtx, state, panicked, err)
		reason := attemptReason(err)
		elapsed := time.Since(start)
		exhausted := job.MaxAttempts > 0 && job.Attempt >= job.MaxAttempts && (outcome == "failed" || outcome == "panic")
		span.SetAttributes(
			attribute.String("job.outcome", outcome),
			attribute.String("job.reason", reason),
			attribute.Bool("job.exhausted", exhausted),
		)
		if err != nil {
			span.SetStatus(otelcodes.Error, reason)
		}
		span.End()
		recordAttemptTelemetry(spanCtx, job, start, elapsed, outcome, reason, exhausted)
	}()
	run := func(innerCtx context.Context) (innerErr error) {
		if innerCtx == nil {
			innerCtx = attemptCtx
		} else if innerCtx.Value(attemptStateKey{}) == nil {
			innerCtx = context.WithValue(innerCtx, attemptStateKey{}, state)
		}
		panicked := true
		defer func() {
			if panicked {
				state.nextPanicked = true
				return
			}
			if innerErr == nil {
				state.nextCompleted = true
			} else {
				state.nextErr = innerErr
			}
		}()
		innerErr = next(innerCtx)
		panicked = false
		return innerErr
	}
	if workerMW != nil {
		mws := workerMW(job)
		for _, mw := range slices.Backward(mws) {
			if mw == nil {
				return errFailed
			}
			prev := state.guardNext(run)
			run = func(innerCtx context.Context) (mwErr error) {
				panicked := true
				defer func() {
					if panicked {
						state.mwPanicked = true
						return
					}
					if mwErr != nil && state.mwErr == nil {
						state.mwErr = mwErr
					}
				}()
				mwErr = mw.Work(innerCtx, job, prev)
				panicked = false
				return mwErr
			}
		}
	}
	return run(attemptCtx)
}

func reconcileAttempt(ctx context.Context, state *attemptState, panicked bool, err error) (string, error) {
	completedWork := state.workCompleted || state.nextCompleted
	if completedWork {
		if panicked || state.nextPanicked || state.mwPanicked {
			return "cancelled", river.JobCancel(errPanic)
		}
		if err != nil || state.nextErr != nil || state.mwErr != nil || state.duplicateNext {
			if err == nil {
				err = state.nextErr
			}
			if err == nil {
				err = state.mwErr
			}
			if err == nil {
				err = errFailed
			}
			return "cancelled", cancelAfterWork(ctx, err)
		}
		return "success", nil
	}
	var workOutcome string
	var workClassified error
	if state.workErr != nil {
		workOutcome, workClassified = classifyFailure(ctx, state.workErr)
		if workOutcome == "cancelled" {
			return workOutcome, workClassified
		}
	}
	if panicked || state.workPanicked || state.nextPanicked || state.mwPanicked {
		return "panic", errPanic
	}
	if err == nil {
		switch {
		case state.workErr != nil:
			return workOutcome, workClassified
		case state.nextErr != nil:
			err = state.nextErr
		case state.mwErr != nil:
			err = state.mwErr
		default:
			err = errFailed
		}
	}
	outcome, classified := classifyFailure(ctx, err)
	if outcome == "interrupted" && state.workErr != nil && workOutcome != "interrupted" {
		return workOutcome, workClassified
	}
	return outcome, classified
}

func cancelAfterWork(ctx context.Context, err error) error {
	outcome, classified := classifyFailure(ctx, err)
	if cancelled, ok := errors.AsType[*river.JobCancelError](classified); ok {
		return cancelled
	}
	if outcome == "interrupted" || classified == nil {
		return river.JobCancel(errFailed)
	}
	return river.JobCancel(classified)
}

func attemptReason(err error) string {
	if cancelled, ok := errors.AsType[*river.JobCancelError](err); ok {
		return cancelled.Unwrap().Error()
	}
	if err != nil {
		return err.Error()
	}
	return ""
}

func recordAttemptTelemetry(ctx context.Context, job *rivertype.JobRow, start time.Time, elapsed time.Duration, outcome, reason string, exhausted bool) {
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
	tracer := otel.Tracer(jobScopeName)
	remote := local.ParseTraceparent(parent)
	if !remote.IsValid() {
		return tracer.Start(ctx, "river.attempt", trace.WithNewRoot(), trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attrs...)) //nolint:spancheck // caller ends returned span
	}
	delayed := !job.CreatedAt.IsZero() && job.ScheduledAt.After(job.CreatedAt.Add(time.Second))
	if job.Attempt <= 1 && !delayed {
		return tracer.Start(trace.ContextWithRemoteSpanContext(ctx, remote), "river.attempt", trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attrs...)) //nolint:spancheck // caller ends returned span
	}
	return tracer.Start(ctx, "river.attempt", trace.WithNewRoot(), trace.WithSpanKind(trace.SpanKindConsumer), //nolint:spancheck // caller ends returned span
		trace.WithLinks(trace.Link{SpanContext: remote}), trace.WithAttributes(attrs...))
}

type ReasonError interface {
	error
	JobReason() string
}

type safeTokenError string

func (e safeTokenError) Error() string { return string(e) }

var reasonPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

func validReasonToken(s string) bool { return reasonPattern.MatchString(s) }

func directSafeReason(err error) error {
	switch err {
	case ErrNotAuthorized, ErrBrokerUnavailable, ErrRejected, ErrUnconfirmed, //nolint:errorlint // single-chain unwrap intentionally refuses joined errors
		ErrMailRejected, ErrMailAuthOrDomain, ErrMailRateLimited, ErrMailUnavailable,
		ErrMailUnconfirmed, ErrMailInvalidReply, ErrMailConcurrent, ErrMailConflict,
		ErrMailRenderFailed, ErrMailReconciliationRequired, ErrMailRevokedAfterUncertain,
		ErrMailRecipientMissing, ErrMailSourceUnavailable:
		return err
	}
	if re, ok := err.(ReasonError); ok { //nolint:errorlint // rejects wrapped ReasonError values that may carry private details
		if _, wraps := err.(interface{ Unwrap() error }); wraps {
			return nil
		}
		if _, wraps := err.(interface{ Unwrap() []error }); wraps {
			return nil
		}
		code := re.JobReason()
		if validReasonToken(code) && re.Error() == code {
			return safeTokenError(code)
		}
	}
	return nil
}

func safeReason(err error) error {
	for ; err != nil; err = errors.Unwrap(err) {
		if reason := directSafeReason(err); reason != nil {
			return reason
		}
	}
	return nil
}

func classifyFailure(ctx context.Context, err error) (string, error) {
	orig := err
	remoteCancel := errors.Is(context.Cause(ctx), rivertype.ErrJobCancelledRemotely)
	for ; err != nil; err = errors.Unwrap(err) {
		if cancel, ok := err.(*river.JobCancelError); ok { //nolint:errorlint // single-chain unwrap intentionally refuses joined errors
			if reason := safeReason(cancel.Unwrap()); reason != nil {
				return "cancelled", river.JobCancel(reason)
			}
			return "cancelled", river.JobCancel(errFailed)
		}
		if reason := directSafeReason(err); reason != nil {
			if remoteCancel {
				return "cancelled", river.JobCancel(reason)
			}
			return "failed", reason
		}
		if !remoteCancel {
			switch err {
			case postgres.ErrCommitUnknown: //nolint:errorlint // single-chain unwrap intentionally refuses joined errors
				return "failed", errCommitUnknown
			case postgres.ErrTarget:
				return "failed", errTargetRejected
			}
			if ctx.Err() == context.Canceled && (err == context.Canceled || err == context.Cause(ctx)) { //nolint:errorlint // single-chain unwrap intentionally refuses joined errors
				return "interrupted", context.Canceled
			}
		}
	}
	if remoteCancel {
		return "cancelled", river.JobCancel(errFailed)
	}
	if errors.Is(orig, postgres.ErrCommitUnknown) {
		return "failed", errCommitUnknown
	}
	switch kind, _ := postgres.Classify(context.WithoutCancel(ctx), orig); kind {
	case postgres.Target:
		return "failed", errTargetRejected
	case postgres.Unavailable:
		return "failed", errDBUnavailable
	case postgres.Timeout:
		return "failed", errDBTimeout
	default:
		return "failed", errFailed
	}
}
