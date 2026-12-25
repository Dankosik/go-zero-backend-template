//go:build integration

package main

import (
	"context"
	"os"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/messaging/orders/internal/jobregistry"
	"example.com/backend/examples/messaging/orders/internal/relayworker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/relay"
)

func main() {
	relayworker.Main(func(worker *relay.Worker) *jobs.Registry {
		publish := worker.Publish
		worker.Publish = func(ctx context.Context, stream string, msg *nats.Msg) (*js.PubAck, error) {
			if err := barrier(ctx, "RELAY_BEFORE_PUBLISH_FILE"); err != nil {
				return nil, err
			}
			ack, err := publish(ctx, stream, msg)
			if err != nil {
				return nil, err
			}
			return ack, barrier(ctx, "RELAY_PUBACK_FILE")
		}
		return jobregistry.Relay(worker)
	})
}

func barrier(ctx context.Context, name string) error {
	if path := os.Getenv(name); path != "" {
		if err := os.WriteFile(path, []byte("reached\n"), 0o600); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}
