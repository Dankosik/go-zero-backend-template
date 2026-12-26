// Package jobs runs River background workers with startup safety checks,
// bounded shutdown, panic/error redaction, and OpenTelemetry instrumentation.
package jobs

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/enqueue"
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

	errStartup = errors.New("job_startup_failed")
)

// StartupReason returns safe operator-facing text for worker startup and shutdown errors.
// For [ErrUnknownKind], it instructs operators to restore a worker with compatible
// job decoders before retrying.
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

// Registry collects River workers, queues, and maintenance-only job kinds before Run.
type Registry struct {
	add         []func(*river.Workers) error
	periodic    []*river.PeriodicJob
	queues      map[string]river.QueueConfig
	queueByKind map[string]string // kind or alias to queue, empty for maintenance only
	checks      []func() error
	invalid     bool
	softStop    time.Duration
	drain       time.Duration
}

// RegisterPeriodic schedules a zero-value T on leader acquisition and every
// interval thereafter (minimum one second). Use one schedule per kind on every eligible leader.
// Consumers must register the same kind on the same queue. Other roles must use
// RegisterMaintenance for that kind and leave the scheduled queue unpolled.
// Scans coalesce while outstanding and must tolerate missed or repeated runs.
func RegisterPeriodic[T river.JobArgs](r *Registry, queue string, every time.Duration) {
	if r == nil {
		return
	}
	var args T
	r.checks = append(r.checks, func() error {
		localQueue, known := r.queueByKind[args.Kind()]
		if !known || queue == "" || every < time.Second {
			return ErrRegistry
		}
		_, polled := r.queues[queue]
		if localQueue == queue || (localQueue == "" && !polled) {
			return nil
		}
		return ErrRegistry
	})
	job := river.NewPeriodicJob(river.PeriodicInterval(every), func() (river.JobArgs, *river.InsertOpts) {
		return args, &river.InsertOpts{
			Queue: queue,
			UniqueOpts: river.UniqueOpts{ByState: []rivertype.JobState{
				rivertype.JobStateAvailable, rivertype.JobStatePending, rivertype.JobStateRunning,
				rivertype.JobStateScheduled, rivertype.JobStateRetryable,
			}},
		}
	}, &river.PeriodicJobOpts{ID: args.Kind(), RunOnStart: true})
	r.periodic = append(r.periodic, job)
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

// Register adds w for job kind T to the shared worker set and configures
// polling of queue with a concurrency limit of maxWorkers for that queue.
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
	registerKind(r, queue, w)
	if isNilValue(w) {
		r.invalid = true
	} else if v, ok := w.(interface{ ValidateWorker() error }); ok {
		r.checks = append(r.checks, v.ValidateWorker)
	}
	r.queues[queue] = river.QueueConfig{MaxWorkers: maxWorkers}
}

// RegisterMaintenance adds a stub for job kind T to the shared worker set for
// startup recognition and leader maintenance. The stub returns ErrRegistry if
// invoked, and this registration adds no queue to poll.
func RegisterMaintenance[T river.JobArgs](r *Registry) {
	if r == nil {
		return
	}
	registerKind(r, "", river.WorkFunc(func(context.Context, *river.Job[T]) error {
		return ErrRegistry
	}))
}

func registerKind[T river.JobArgs](r *Registry, queue string, w river.Worker[T]) {
	var args T
	if r.queueByKind == nil {
		r.queueByKind = make(map[string]string)
	}
	r.queueByKind[args.Kind()] = queue
	if aliases, ok := any(args).(river.JobArgsWithKindAliases); ok {
		for _, alias := range aliases.KindAliases() {
			r.queueByKind[alias] = queue
		}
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

// Run validates r, checks retained kinds and periodic insert privileges, starts
// a River client on pool, and waits for cancellation and bounded drain.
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
	client, err := r.newClient(pool, softStop)
	if err != nil {
		return err
	}
	if err := r.checkDatabase(ctx, pool); err != nil {
		return err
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

func (r *Registry) checkDatabase(ctx context.Context, pool *pgxpool.Pool) error {
	var unknown, allowed bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (
		SELECT FROM app.river_job WHERE kind <> ALL($1::text[])
	), NOT $2::boolean OR (`+enqueue.InsertAccess+`)`,
		slices.Collect(maps.Keys(r.queueByKind)), len(r.periodic) > 0).Scan(&unknown, &allowed); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return errStartup
	}
	if unknown {
		return ErrUnknownKind
	}
	if !allowed {
		return ErrAccess
	}
	return nil
}

func (r *Registry) newClient(pool *pgxpool.Pool, softStop time.Duration) (*river.Client[pgx.Tx], error) {
	workers := river.NewWorkers()
	for _, add := range r.add {
		if err := add(workers); err != nil {
			return nil, ErrRegistry
		}
	}
	for _, check := range r.checks {
		if check() != nil {
			return nil, ErrRegistry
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
		return nil, ErrRegistry
	}
	if _, err := client.PeriodicJobs().AddManySafely(r.periodic); err != nil {
		return nil, ErrRegistry
	}
	return client, nil
}
