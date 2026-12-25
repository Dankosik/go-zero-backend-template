package jobregistry

import (
	"github.com/riverqueue/river"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
)

func Local(worker river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry {
	r := jobs.NewRegistry()
	jobs.Register(r, "default", 2, worker)
	jobs.RegisterMaintenance[outbox.PublishEventV1](r)
	return r
}

func Relay[W river.Worker[outbox.PublishEventV1]](worker W) *jobs.Registry {
	r := jobs.NewRegistry()
	jobs.RegisterMaintenance[expiry.DraftExpiryCheck](r)
	jobs.Register(r, outbox.Queue, 2, worker)
	return r
}
