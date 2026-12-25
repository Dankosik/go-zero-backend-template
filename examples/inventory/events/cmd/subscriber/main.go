package main

import (
	"context"

	"example.com/backend/examples/inventory/events/subscriber"
	"example.com/backend/internal/platform/inbox/runner"
)

type Config = runner.Config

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

//nolint:unused // invoked by tests/adoption/testdata/saga/subscriber_test.go
func run(ctx context.Context, cfg Config) error {
	return inventorySubscriber().Run(ctx, cfg)
}

func main() {
	inventorySubscriber().Main("examples/inventory/events/cmd/subscriber/subscriber.yaml")
}
