package worker

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

type Config struct {
	Postgres  postgres.Config
	JetStream jetstream.Config
	Telemetry *telemetry.Config
}

func (c *Config) TelemetryConfig() *telemetry.Config { return c.Telemetry }

func RunWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	client, err := jetstream.Open(startup, cfg.JetStream)
	cancel()
	if err != nil {
		if errors.Is(err, jetstream.ErrConfig) {
			return jobs.ErrConfig
		}
		return err
	}
	err = Run(ctx, pool, client.Publish)
	if errors.Is(err, jobs.ErrDrainTimeout) {
		return err
	}
	drain, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	drainErr := client.Drain(drain)
	stop()
	return errors.Join(err, drainErr)
}

func Run(ctx context.Context, pool *pgxpool.Pool, publish func(context.Context, string, *nats.Msg) (*js.PubAck, error)) error {
	if publish == nil {
		return jobs.ErrConfig
	}
	if pool == nil {
		return jobs.ErrAccess
	}
	routes := outcome.Routes()
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := routes.CheckAccess(startup, pool)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return nil //nolint:nilerr // clean exit when parent context cancels startup
		}
		return jobs.ErrAccess
	}
	registry := jobregistry.Relay(&relay.Worker{
		Authorize: func(ctx context.Context, id int64, pub outbox.PublishEventV1) error {
			return routes.Authorize(ctx, pool, id, pub)
		},
		Publish: publish,
	})
	return jobs.Run(ctx, pool, registry)
}
