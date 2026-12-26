package jobregistry

import (
	"github.com/riverqueue/river"

	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
)

func PaymentWorker(maxWorkers int, worker *payworker.Worker) *jobs.Registry {
	r := payworker.NewRegistry(maxWorkers, worker)
	jobs.RegisterMaintenance[outbox.PublishEventV1](r)
	return r
}

func Relay[W river.Worker[outbox.PublishEventV1]](worker W) *jobs.Registry {
	r := jobs.NewRegistry()
	payworker.RegisterMaintenance(r)
	jobs.Register(r, outbox.Queue, 1, worker)
	return r
}
