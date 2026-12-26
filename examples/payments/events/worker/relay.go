package worker

import (
	"example.com/backend/examples/payments/events/jobregistry"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/outbox/relay"
)

func Relay() relay.Runner {
	return relay.Runner{
		Owner:       "payments",
		ServiceName: "payments-relay",
		CheckAccess: payworker.CheckEventsMode,
		Register:    jobregistry.Relay[*relay.Worker],
	}
}
