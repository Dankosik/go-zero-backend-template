package relayworker

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/messaging/orders/internal/obligation"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
)

type Config = relay.Config

func Relay(register func(*relay.Worker) *jobs.Registry) relay.Runner {
	return relay.Runner{
		Owner:       "orders",
		ServiceName: "orders-worker",
		CheckAccess: obligation.CheckAccess,
		Authorize: func(ctx context.Context, pool *pgxpool.Pool, jobID int64, pub outbox.PublishEventV1) error {
			return obligation.Check(ctx, pool, jobID, pub)
		},
		Register: register,
	}
}

func Main(register func(*relay.Worker) *jobs.Registry) {
	Relay(register).Main("examples/messaging/orders/etc/orders-worker.yaml")
}
