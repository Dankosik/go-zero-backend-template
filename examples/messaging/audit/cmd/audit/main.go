package main

import (
	"context"

	"example.com/backend/examples/messaging/audit/internal/consumer"
	"example.com/backend/examples/messaging/internal/drafted"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/runner"
)

type config = runner.Config

func auditSubscriber() runner.Subscriber {
	return runner.Subscriber{
		Owner:       "audit",
		ServiceName: "audit",
		Stream:      drafted.Destination,
		Subject:     drafted.Subject,
		CheckAccess: consumer.CheckAccess,
		Apply: func(string) (inbox.Apply, error) {
			return consumer.Apply, nil
		},
	}
}

func run(ctx context.Context, cfg config) error {
	return auditSubscriber().Run(ctx, cfg)
}

func main() {
	auditSubscriber().Main("examples/messaging/audit/etc/audit.yaml")
}
