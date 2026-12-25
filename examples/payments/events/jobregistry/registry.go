package jobregistry

import (
	"github.com/riverqueue/river"

	payenqueue "example.com/backend/examples/payments/enqueue"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
)

func PaymentWorker(maxWorkers int, worker river.Worker[payenqueue.Args]) *jobs.Registry {
	r := jobs.NewRegistry()
	r.SetStopBudget(payworker.DefaultSoftStop, payworker.DefaultDrain)
	jobs.Register(r, payenqueue.Queue, maxWorkers, worker)
	jobs.RegisterMaintenance[outbox.PublishEventV1](r)
	return r
}

func Relay[W river.Worker[outbox.PublishEventV1]](worker W) *jobs.Registry {
	r := jobs.NewRegistry()
	jobs.RegisterMaintenance[payenqueue.Args](r)
	jobs.Register(r, outbox.Queue, 1, worker)
	return r
}
