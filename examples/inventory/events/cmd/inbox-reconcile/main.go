package main

import (
	"example.com/backend/examples/inventory/events/subscriber"
	"example.com/backend/internal/platform/inbox/reconcile"
)

var command = reconcile.Command{
	Owner:                    "inventory",
	Stream:                   subscriber.Stream,
	Filter:                   subscriber.PaymentOutcome.Subject,
	AllowHistoricalScanNames: true,
}

func main() {
	reconcile.Main(command)
}
