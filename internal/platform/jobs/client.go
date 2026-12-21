package jobs

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"example.com/backend/internal/platform/jobs/enqueue"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
	"github.com/zeromicro/go-zero/core/logx"
)

var (
	ErrRegistry          = errors.New("job_registry_invalid")
	ErrUnknownKind       = errors.New("job_kind_unregistered")
	ErrDrainTimeout      = errors.New("job_drain_timeout")
	ErrAccess            = errors.New("job_access_check_failed")
	ErrNotAuthorized     = errors.New("publication_not_authorized")
	ErrBrokerUnavailable = errors.New("publication_unavailable")
	ErrRejected          = errors.New("publication_rejected")
	ErrUnconfirmed       = errors.New("publication_unconfirmed")
	errStartup           = errors.New("job_startup_failed")
	errFailed            = errors.New("job_failed")
	errPanic             = errors.New("job_panic")
)

func StartupReason(err error) string {
	switch {
	case errors.Is(err, ErrRegistry):
		return ErrRegistry.Error()
	case errors.Is(err, ErrUnknownKind):
		return "job_kind_unregistered, restore a worker with compatible job decoders before retrying"
	case errors.Is(err, ErrAccess):
		return ErrAccess.Error()
	case errors.Is(err, ErrDrainTimeout):
		return ErrDrainTimeout.Error()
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
	workers *river.Workers
	queues  map[string]river.QueueConfig
	kinds   []string
	checks  []func() error
}

func NewRegistry() *Registry {
	return &Registry{workers: river.NewWorkers(), queues: make(map[string]river.QueueConfig)}
}

type boundedWorker[T river.JobArgs] struct {
	river.Worker[T]
}

func (boundedWorker[T]) Timeout(*river.Job[T]) time.Duration { return inheritClientTimeout }

func Register[T river.JobArgs](r *Registry, queue string, maxWorkers int, worker river.Worker[T]) {
	if old, ok := r.queues[queue]; ok && old.MaxWorkers != maxWorkers {
		panic(ErrRegistry)
	}
	registerKind(r, worker)
	if v, ok := worker.(interface{ ValidateWorker() error }); ok {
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
	river.AddWorker(r.workers, boundedWorker[T]{worker})
	var args T
	r.kinds = append(r.kinds, args.Kind())
	if aliases, ok := any(args).(river.JobArgsWithKindAliases); ok {
		r.kinds = append(r.kinds, aliases.KindAliases()...)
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
	cfg := config()
	cfg.Workers, cfg.Queues = r.workers, r.queues
	cfg.FetchOnlyKnownKinds = true
	cfg.Plugins = []rivertype.Plugin{&admission{parent: ctx}}
	client, err := river.NewClient(riverpgxv5.New(pool), cfg)
	if err != nil {
		return ErrRegistry
	}
	var unknown bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (
		SELECT FROM app.river_job WHERE kind <> ALL($1::text[])
	)`, r.kinds).Scan(&unknown); err != nil {
		return errStartup
	}
	if unknown {
		return ErrUnknownKind
	}
	if err := client.Start(ctx); err != nil {
		return errStartup
	}
	select {
	case <-client.Stopped():
		return nil
	case <-ctx.Done():
	}
	select {
	case <-client.Stopped():
		return nil
	case <-time.After(drainTimeout):
		return ErrDrainTimeout
	}
}

type admission struct {
	river.MiddlewareDefaults
	parent context.Context
}

func (a admission) Work(ctx context.Context, job *rivertype.JobRow, next func(context.Context) error) (err error) {
	if a.parent.Err() != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(drainTimeout - softStopTimeout):
			return errFailed
		}
	}
	start := time.Now()
	defer func() {
		outcome := "success"
		if recover() != nil {
			outcome, err = "panic", errPanic
		} else if err != nil {
			outcome, err = classifyFailure(ctx, err)
		}
		var reason string
		if err != nil {
			reason = err.Error()
		}
		logx.WithContext(ctx).WithDuration(time.Since(start)).Infow("river attempt",
			logx.Field("queue", job.Queue), logx.Field("kind", job.Kind),
			logx.Field("attempt", job.Attempt), logx.Field("outcome", outcome),
			logx.Field("reason", reason),
			logx.Field("overdue_ms", max(0, start.Sub(job.ScheduledAt).Milliseconds())))
	}()
	return next(ctx)
}

func classifyFailure(ctx context.Context, err error) (string, error) {
	for ; err != nil; err = errors.Unwrap(err) {
		if _, ok := err.(*river.JobCancelError); ok {
			return "cancelled", river.JobCancel(errFailed)
		}
		switch err {
		case ErrNotAuthorized, ErrBrokerUnavailable, ErrRejected, ErrUnconfirmed:
			return "failed", err
		}
		if ctx.Err() == context.Canceled && (err == context.Canceled || err == context.Cause(ctx)) {
			return "interrupted", context.Canceled
		}
	}
	return "failed", errFailed
}
