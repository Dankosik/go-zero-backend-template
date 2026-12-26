package jobs

import (
	"context"
	"reflect"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
)

type Registry struct {
	add         []func(*river.Workers) error
	periodic    []*river.PeriodicJob
	queues      map[string]river.QueueConfig
	queueByKind map[string]string
	checks      []func() error
	invalid     bool
	softStop    time.Duration
	drain       time.Duration
}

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

func NewRegistry() *Registry {
	return &Registry{queues: make(map[string]river.QueueConfig)}
}

func (r *Registry) SetStopBudget(softStop, drain time.Duration) {
	if r == nil {
		return
	}
	r.softStop = softStop
	r.drain = drain
}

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
