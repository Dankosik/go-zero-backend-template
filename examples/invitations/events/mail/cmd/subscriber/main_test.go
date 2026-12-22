package main

import (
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
