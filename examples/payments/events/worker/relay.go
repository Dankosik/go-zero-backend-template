package worker

import (
	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/internal/platform/outbox/relay"
)

func Relay() relay.Runner {
	return relay.Runner{
		Owner:       "payments",
		ServiceName: "payments-relay",
		Register:    jobregistry.Relay[*relay.Worker],
	}
}
