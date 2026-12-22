package worker

import (
	"testing"

	"example.com/backend/internal/platform/runtime"
)

func TestRelayConfigLoadsExampleYAML(t *testing.T) {
	var cfg Config
	if err := local.LoadWithOptional("../cmd/worker/worker.yaml", &cfg); err != nil {
		t.Fatalf("worker.yaml failed to load: %v", err)
	}
	if cfg.Postgres.Database != "invitations" || cfg.Postgres.User != "invitations_worker" ||
		cfg.JetStream.URL != "tls://broker.test:4222" {
		t.Fatalf("unexpected relay worker.yaml config: %+v", cfg)
	}
}
