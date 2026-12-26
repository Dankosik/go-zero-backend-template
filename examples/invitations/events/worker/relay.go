package worker

import "example.com/backend/internal/platform/outbox/relay"

func Relay() relay.Runner {
	return relay.Runner{
		Owner:       "invitations",
		ServiceName: "invitations-relay",
		Register:    relay.SingleQueue(1),
	}
}
