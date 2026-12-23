package main

import (
	"context"

	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/examples/invitations/events/mail/subscriber"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/runner"
)

type Config = runner.Config

func mailSubscriber() runner.Subscriber {
	return runner.Subscriber{
		Owner:       "mail",
		ServiceName: "mail-subscriber",
		Stream:      contract.Stream,
		Subject:     contract.Created.Subject,
		CheckAccess: subscriber.CheckAccess,
		Apply: func(string) (inbox.Apply, error) {
			return subscriber.NewApply()
		},
	}
}

func run(ctx context.Context, cfg Config) error {
	return mailSubscriber().Run(ctx, cfg)
}

func main() {
	mailSubscriber().Main("examples/invitations/events/mail/cmd/subscriber/subscriber.yaml")
}
