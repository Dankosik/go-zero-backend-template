package jobs

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/otelcache"
)

const jobScopeName = "example.com/backend/internal/platform/jobs"

var (
	ErrConfig         = enqueue.ErrConfig
	ErrRegistry       = enqueue.ErrRegistry
	ErrUnknownKind    = errors.New("job_kind_unregistered")
	ErrDrainTimeout   = errors.New("job_drain_timeout")
	ErrAccess         = enqueue.ErrAccess
	errStartup        = errors.New("job_startup_failed")
	errFailed         = errors.New("job_failed")
	errPanic          = errors.New("job_panic")
	errCommitUnknown  = errors.New("job_commit_unknown")
	errTargetRejected = errors.New("job_target_rejected")
	errDBUnavailable  = errors.New("job_db_unavailable")
	errDBTimeout      = errors.New("job_db_timeout")
)

type jobMetrics struct {
	attempts metric.Int64Counter
	duration metric.Float64Histogram
}

var cachedJobMetrics otelcache.Cache[jobMetrics]

func jobInstruments() jobMetrics {
	return cachedJobMetrics.Get(jobScopeName, func(meter metric.Meter) jobMetrics {
		attempts, _ := meter.Int64Counter("jobs_attempts_total")
		duration, _ := meter.Float64Histogram("jobs_attempt_duration_seconds", otelcache.DurationBucketBoundaries())
		return jobMetrics{attempts: attempts, duration: duration}
	})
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

type attemptOutcome string

const (
	outcomeSuccess     attemptOutcome = "success"
	outcomeFailed      attemptOutcome = "failed"
	outcomePanic       attemptOutcome = "panic"
	outcomeCancelled   attemptOutcome = "cancelled"
	outcomeInterrupted attemptOutcome = "interrupted"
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
	add      []func(*river.Workers, *admission) error
	queues   map[string]river.QueueConfig
	kinds    []string
	checks   []func() error
	invalid  bool
	softStop time.Duration
	drain    time.Duration
}

func NewRegistry() *Registry {
	return &Registry{
		queues: make(map[string]river.QueueConfig),
	}
}

func (r *Registry) SetStopBudget(softStop, drain time.Duration) {
	if r == nil {
		return
	}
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
		river.WorkerMiddlewareFunc(func(ctx context.Context, job *rivertype.JobRow, next func(context.Context) error) error {
			return w.admission.work(ctx, job, w.Worker.Middleware, next)
		}),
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
	registerKind(r, worker)
	if isNilValue(worker) {
		r.invalid = true
	} else if v, ok := worker.(interface{ ValidateWorker() error }); ok {
		r.checks = append(r.checks, v.ValidateWorker)
	}
	r.queues[queue] = river.QueueConfig{MaxWorkers: maxWorkers}
}

func RegisterMaintenance[T river.JobArgs](r *Registry) {
	if r == nil {
		return
	}
	registerKind(r, river.WorkFunc(func(context.Context, *river.Job[T]) error {
		return ErrRegistry
	}))
}

func registerKind[T river.JobArgs](r *Registry, worker river.Worker[T]) {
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
	r.add = append(r.add, func(workers *river.Workers, adm *admission) error {
		return river.AddWorkerSafely(workers, boundedWorker[T]{Worker: worker, admission: adm})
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
	adm := &admission{done: ctx.Done(), stopWait: softStop + (drain-softStop)/2}
	workers := river.NewWorkers()
	for _, add := range r.add {
		if err := add(workers, adm); err != nil {
			return ErrRegistry
		}
	}
	for _, check := range r.checks {
		if check() != nil {
			return ErrRegistry
		}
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

type admission struct {
	done     <-chan struct{}
	stopWait time.Duration
}

func (a admission) stopping() bool {
	select {
	case <-a.done:
		return true
	default:
		return false
	}
}

func (a admission) waitForStop(ctx context.Context) error {
	wait := a.stopWait
	if wait <= 0 {
		wait = softStopTimeout + (drainTimeout-softStopTimeout)/2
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

func (a admission) work(
	ctx context.Context,
	job *rivertype.JobRow,
	workerMW func(*rivertype.JobRow) []rivertype.WorkerMiddleware,
	next func(context.Context) error,
) (err error) {
	if a.stopping() {
		return a.waitForStop(ctx)
	}
	start := time.Now()
	var meta struct {
		Traceparent string `json:"traceparent"`
		OpRef       string `json:"op_ref"`
	}
	if len(job.Metadata) > 0 {
		_ = json.Unmarshal(job.Metadata, &meta)
	}
	if correlation.ValidOperationRef(meta.OpRef) {
		ctx = local.WithOperationRef(ctx, meta.OpRef)
	}
	spanCtx, span := startJobSpan(ctx, job, meta.Traceparent, correlation.OperationRef(ctx))
	state := &attemptState{}
	attemptCtx := context.WithValue(spanCtx, attemptStateKey{}, state)
	defer func() {
		panicked := recover() != nil
		var outcome attemptOutcome
		outcome, err = reconcileAttempt(spanCtx, state, panicked, err)
		reason := attemptReason(err)
		elapsed := time.Since(start)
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
		recordAttemptTelemetry(spanCtx, job, start, elapsed, outcome, reason, exhausted)
	}()
	run, ok := buildAttemptChain(attemptCtx, job, state, workerMW, next)
	if !ok {
		return errFailed
	}
	return run(attemptCtx)
}

func wrapAttemptNext(attemptCtx context.Context, state *attemptState, next func(context.Context) error) func(context.Context) error {
	return func(innerCtx context.Context) (innerErr error) {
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
}

func wrapAttemptMiddleware(job *rivertype.JobRow, state *attemptState, mw rivertype.WorkerMiddleware, next func(context.Context) error) func(context.Context) error {
	prev := state.guardNext(next)
	return func(innerCtx context.Context) (mwErr error) {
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

func buildAttemptChain(
	attemptCtx context.Context,
	job *rivertype.JobRow,
	state *attemptState,
	workerMW func(*rivertype.JobRow) []rivertype.WorkerMiddleware,
	next func(context.Context) error,
) (func(context.Context) error, bool) {
	run := wrapAttemptNext(attemptCtx, state, next)
	if workerMW == nil {
		return run, true
	}
	for _, mw := range slices.Backward(workerMW(job)) {
		if mw == nil {
			return nil, false
		}
		run = wrapAttemptMiddleware(job, state, mw, run)
	}
	return run, true
}

func reconcileAttempt(ctx context.Context, state *attemptState, panicked bool, err error) (attemptOutcome, error) {
	completedWork := state.workCompleted || state.nextCompleted
	if completedWork {
		if panicked || state.nextPanicked || state.mwPanicked {
			return outcomeCancelled, river.JobCancel(errPanic)
		}
		if err != nil || state.nextErr != nil || state.mwErr != nil || state.duplicateNext {
			return outcomeCancelled, cancelAfterWork(ctx, cmp.Or(err, state.nextErr, state.mwErr, errFailed))
		}
		return outcomeSuccess, nil
	}
	var workOutcome attemptOutcome
	var workClassified error
	if state.workErr != nil {
		workOutcome, workClassified = classifyFailure(ctx, state.workErr)
		if workOutcome == outcomeCancelled {
			return workOutcome, workClassified
		}
	}
	if panicked || state.workPanicked || state.nextPanicked || state.mwPanicked {
		return outcomePanic, errPanic
	}
	if err == nil {
		if state.workErr != nil {
			return workOutcome, workClassified
		}
		err = cmp.Or(state.nextErr, state.mwErr, errFailed)
	}
	outcome, classified := classifyFailure(ctx, err)
	if outcome == outcomeInterrupted && state.workErr != nil && workOutcome != outcomeInterrupted {
		return workOutcome, workClassified
	}
	return outcome, classified
}

func cancelAfterWork(ctx context.Context, err error) error {
	outcome, classified := classifyFailure(ctx, err)
	if cancelled, ok := errors.AsType[*river.JobCancelError](classified); ok {
		return cancelled
	}
	if outcome == outcomeInterrupted || classified == nil {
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

func recordAttemptTelemetry(ctx context.Context, job *rivertype.JobRow, start time.Time, elapsed time.Duration, outcome attemptOutcome, reason string, exhausted bool) {
	m := jobInstruments()
	m.attempts.Add(ctx, 1, metric.WithAttributes(
		attribute.String("job.queue", job.Queue),
		attribute.String("job.kind", job.Kind),
		attribute.String("job.outcome", string(outcome)),
		attribute.Bool("job.exhausted", exhausted),
	))
	m.duration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(
		attribute.String("job.queue", job.Queue),
		attribute.String("job.kind", job.Kind),
		attribute.String("job.outcome", string(outcome)),
	))
	logx.WithContext(ctx).WithDuration(elapsed).Infow("river attempt",
		logx.Field("job_id", job.ID),
		logx.Field("queue", job.Queue), logx.Field("kind", job.Kind),
		logx.Field("attempt", job.Attempt), logx.Field("max_attempts", job.MaxAttempts),
		logx.Field("exhausted", exhausted),
		logx.Field("outcome", string(outcome)), logx.Field("reason", reason),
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
	delayed := !job.CreatedAt.IsZero() && job.ScheduledAt.After(job.CreatedAt.Add(time.Second))
	retry := job.Attempt > 1 || delayed
	return correlation.StartAttempt(ctx, correlation.Attempt{
		Scope:  jobScopeName,
		Name:   "river.attempt",
		Parent: parent,
		Retry:  retry,
	},
		trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attrs...))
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
	if isNilValue(err) {
		return nil
	}
	re, ok := err.(ReasonError) //nolint:errorlint // rejects wrapped ReasonError values that may carry private details
	if !ok {
		return nil
	}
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
	return nil
}

func safeReason(err error) error {
	for ; !isNilValue(err); err = errors.Unwrap(err) {
		if reason := directSafeReason(err); reason != nil {
			return reason
		}
	}
	return nil
}

func pruneNilErrors(err error) (bool, error) {
	if err == nil {
		return false, nil
	}
	if isNilValue(err) {
		return true, nil
	}
	switch u := err.(type) { //nolint:errorlint // explicit tree walk removes typed-nil nodes before stdlib unwrap
	case interface{ Unwrap() error }:
		changed, pruned := pruneNilErrors(u.Unwrap())
		if !changed {
			return false, err
		}
		return true, pruned
	case interface{ Unwrap() []error }:
		errs := u.Unwrap()
		var kept []error
		changed := false
		for i, sub := range errs {
			subChanged, pruned := pruneNilErrors(sub)
			if !changed && subChanged {
				changed = true
				kept = append(kept, errs[:i]...)
			}
			if changed && pruned != nil {
				kept = append(kept, pruned)
			}
		}
		if !changed {
			return false, err
		}
		if len(kept) == 1 {
			return true, kept[0]
		}
		return true, errors.Join(kept...)
	default:
		return false, err
	}
}

func classifyFailure(ctx context.Context, err error) (outcome attemptOutcome, classified error) {
	orig := err
	var remoteCancel, cancelled bool
	defer func() {
		if recover() != nil {
			if remoteCancel || cancelled {
				outcome, classified = outcomeCancelled, river.JobCancel(errFailed)
				return
			}
			outcome, classified = outcomeFailed, errFailed
		}
	}()
	cause := context.Cause(ctx)
	_, cleanCause := pruneNilErrors(cause)
	remoteCancel = errors.Is(cleanCause, rivertype.ErrJobCancelledRemotely)
	if isNilValue(orig) {
		if remoteCancel {
			return outcomeCancelled, river.JobCancel(errFailed)
		}
		return outcomeFailed, errFailed
	}
	if outcome, classified := classifyErrorChain(ctx, err, cause, remoteCancel, &cancelled); classified != nil {
		return outcome, classified
	}
	if remoteCancel {
		return outcomeCancelled, river.JobCancel(errFailed)
	}
	return classifyPostgresFailure(ctx, orig)
}

func classifyErrorChain(ctx context.Context, err, cause error, remoteCancel bool, cancelled *bool) (attemptOutcome, error) {
	causeComparable := cause != nil && reflect.ValueOf(cause).Comparable()
	for ; !isNilValue(err); err = errors.Unwrap(err) {
		if cancel, ok := err.(*river.JobCancelError); ok { //nolint:errorlint // single-chain unwrap intentionally refuses joined errors
			*cancelled = true
			if reason := safeReason(cancel.Unwrap()); reason != nil {
				return outcomeCancelled, river.JobCancel(reason)
			}
			return outcomeCancelled, river.JobCancel(errFailed)
		}
		if reason := directSafeReason(err); reason != nil {
			if remoteCancel {
				return outcomeCancelled, river.JobCancel(reason)
			}
			return outcomeFailed, reason
		}
		if remoteCancel {
			continue
		}
		switch err {
		case postgres.ErrCommitUnknown: //nolint:errorlint // single-chain unwrap intentionally refuses joined errors
			return outcomeFailed, errCommitUnknown
		case postgres.ErrTarget:
			return outcomeFailed, errTargetRejected
		}
		if ctx.Err() == context.Canceled && (err == context.Canceled || (causeComparable && err == cause)) { //nolint:errorlint // single-chain unwrap intentionally refuses joined errors
			return outcomeInterrupted, context.Canceled
		}
	}
	return "", nil
}

func classifyPostgresFailure(ctx context.Context, orig error) (attemptOutcome, error) {
	_, clean := pruneNilErrors(orig)
	if errors.Is(clean, postgres.ErrCommitUnknown) {
		return outcomeFailed, errCommitUnknown
	}
	switch kind, _ := postgres.Classify(context.WithoutCancel(ctx), clean); kind {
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
