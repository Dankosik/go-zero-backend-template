package worker

import (
	"context"
	"errors"
	"testing"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/runtime"
)

func TestRelayConfigLoadsExampleYAML(t *testing.T) {
	var cfg Config
	if err := local.LoadWithOptional("../cmd/relay/relay.yaml", &cfg); err != nil {
		t.Fatalf("relay.yaml failed to load: %v", err)
	}
	if cfg.Postgres.Database != "payments" || cfg.Postgres.User != "payments_worker" ||
		cfg.JetStream.URL != "tls://broker.test:4222" {
		t.Fatalf("unexpected relay.yaml config: %+v", cfg)
	}
}

func TestRelayRunFailClosed(t *testing.T) {
	noop := func(context.Context, string, *nats.Msg) (*js.PubAck, error) { return nil, nil }
	if err := Run(t.Context(), nil, nil); !errors.Is(err, jobs.ErrConfig) {
		t.Fatalf("Run nil publish = %v, want jobs.ErrConfig", err)
	}
	if err := Run(t.Context(), nil, noop); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("Run nil pool = %v, want jobs.ErrAccess", err)
	}
}
