package main

import (
	"context"
	"errors"
	"testing"

	"example.com/backend/internal/platform/runtime"
)

func TestSubscriberConfigLoadsExampleYAML(t *testing.T) {
	var cfg Config
	if err := local.LoadWithOptional("subscriber.yaml", &cfg); err != nil {
		t.Fatalf("subscriber.yaml failed to load: %v", err)
	}
	if cfg.Postgres.Database != "mail" || cfg.Postgres.User != "mail_worker" ||
		cfg.LogicalConsumer != "mail.invitation_created" || cfg.Durable != "MAIL_INVITATION_CREATED" || cfg.Generation != "g1" {
		t.Fatalf("unexpected subscriber.yaml config: %+v", cfg)
	}
}

func TestRunPreservesStartupCancellation(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	err := run(canceled, Config{
		LogicalConsumer: "mail.invitation_created",
		Durable:         "MAIL_INVITATION_CREATED",
		Generation:      "g1",
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("run(canceled) = %v, want context.Canceled", err)
	}
}
