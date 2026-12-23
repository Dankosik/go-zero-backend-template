package relayworker

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/examples/messaging/orders/internal/jobregistry"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/runtime"
)

func TestExampleConfig(t *testing.T) {
	var c Config
	if err := local.LoadWithOptional("../../etc/orders-worker.yaml", &c); err != nil {
		t.Fatalf("load orders-worker.yaml: %v", err)
	}
	if c.Postgres.Database != "orders" || c.Postgres.User != "orders_worker" ||
		c.JetStream.URL != "tls://127.0.0.1:4222" || c.Telemetry != nil {
		t.Fatalf("unexpected orders-worker.yaml config: %+v", c)
	}
}

func TestRelayValidationAndStartupCancellation(t *testing.T) {
	if err := Relay(nil).Run(t.Context(), Config{}); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("Relay(nil).Run = %v, want jobs.ErrRegistry", err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	runner := Relay(func(w *relay.Worker) *jobs.Registry { return jobregistry.Relay(w) })
	if err := runner.Run(canceled, Config{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Relay().Run(canceled) = %v, want context.Canceled", err)
	}
}
