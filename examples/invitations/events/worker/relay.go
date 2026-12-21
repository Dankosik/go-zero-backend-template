package worker

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/invitations/events/producer"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
)

func Run(ctx context.Context, pool *pgxpool.Pool, publish func(context.Context, string, *nats.Msg) (*js.PubAck, error)) error {
	routes := producer.Routes()
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := routes.CheckAccess(startup, pool)
	cancel()
	if err != nil {
		return jobs.ErrAccess
	}
	registry := jobs.NewRegistry()
	jobs.Register(registry, outbox.Queue, 1, &relay.Worker{
		Authorize: func(ctx context.Context, id int64, pub outbox.PublishEventV1) error {
			return routes.Authorize(ctx, pool, id, pub)
		},
		Publish: publish,
	})
	return jobs.Run(ctx, pool, registry)
}
