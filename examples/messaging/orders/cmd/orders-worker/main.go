package main

import (
	"example.com/backend/examples/messaging/orders/internal/jobregistry"
	"example.com/backend/examples/messaging/orders/internal/relayworker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/relay"
)

func main() {
	relayworker.Main(func(worker *relay.Worker) *jobs.Registry {
		return jobregistry.Relay(worker)
	})
}
