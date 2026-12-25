package main

import (
	"example.com/backend/examples/inventory/events/subscriber"
	"example.com/backend/internal/platform/inbox/runner"
)

func inventorySubscriber() runner.Subscriber {
	return runner.Subscriber{
		Owner:       "inventory",
		ServiceName: "inventory-subscriber",
		Stream:      subscriber.Stream,
		Subject:     subscriber.PaymentOutcome.Subject,
		CheckAccess: subscriber.CheckStockAccess,
		Apply:       subscriber.NewConsumerApply,
	}
}

func main() {
	inventorySubscriber().Main("examples/inventory/events/cmd/subscriber/subscriber.yaml")
}
