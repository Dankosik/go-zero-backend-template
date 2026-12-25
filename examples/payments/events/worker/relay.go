package worker

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/internal/platform/outbox/relay"
)

type Config = relay.Config

func Relay() relay.Runner {
	return relay.Runner{
		Owner:       "payments",
		ServiceName: "payments-relay",
		Routes:      outcome.Routes(),
		Register:    jobregistry.Relay[*relay.Worker],
	}
}

func Run(ctx context.Context, pool *pgxpool.Pool, publish func(context.Context, string, *nats.Msg) (*js.PubAck, error)) error {
	return Relay().RunWithPublisher(ctx, pool, publish)
}
