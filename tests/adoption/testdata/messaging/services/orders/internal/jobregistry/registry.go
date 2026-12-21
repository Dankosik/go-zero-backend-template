package jobregistry

import (
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/expiry"
)

func Local(worker river.Worker[expiry.DraftExpiryCheck]) *jobs.Registry {
	r := jobs.NewRegistry()
	jobs.Register(r, "default", 2, worker)
	jobs.RegisterMaintenance[outbox.PublishEventV1](r)
	return r
}

func Relay(worker river.Worker[outbox.PublishEventV1]) *jobs.Registry {
	r := jobs.NewRegistry()
	jobs.RegisterMaintenance[expiry.DraftExpiryCheck](r)
	jobs.Register(r, outbox.Queue, 2, worker)
	return r
}
