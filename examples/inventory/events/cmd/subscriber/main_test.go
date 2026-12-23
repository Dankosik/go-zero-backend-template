package main

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/examples/inventory/events/subscriber"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

func TestSubscriberConfigLoadsExampleYAML(t *testing.T) {
	var cfg Config
	if err := local.LoadWithOptional("subscriber.yaml", &cfg); err != nil {
		t.Fatalf("subscriber.yaml failed to load: %v", err)
	}
	if cfg.Postgres.Database != "inventory" || cfg.Postgres.User != "inventory_worker" ||
		cfg.LogicalConsumer != "inventory.payment_outcome" || cfg.Durable != "INVENTORY_PAYMENT_OUTCOME" || cfg.Generation != "g1" {
		t.Fatalf("unexpected subscriber.yaml config: %+v", cfg)
	}
}

func TestRunRejectsInvalidConfig(t *testing.T) {
	if err := run(t.Context(), Config{}); !errors.Is(err, subscriber.ErrConfig) {
		t.Fatalf("empty config = %v, want ErrConfig", err)
	}
	if err := run(t.Context(), Config{LogicalConsumer: " inv ", Durable: "D", Generation: "g1"}); !errors.Is(err, subscriber.ErrConfig) {
		t.Fatalf("padded consumer = %v, want ErrConfig", err)
	}
	if err := run(t.Context(), Config{LogicalConsumer: "inv", Durable: "D", Generation: "g1"}); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("missing postgres config = %v, want postgres.ErrConfig", err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(canceled, Config{LogicalConsumer: "inv", Durable: "D", Generation: "g1"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled startup = %v, want context.Canceled", err)
	}
}
