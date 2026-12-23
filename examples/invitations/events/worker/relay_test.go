package worker

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jobs"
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

func TestRelayRunFailClosedAndPreservesStartupCancellation(t *testing.T) {
	noop := func(context.Context, string, *nats.Msg) (*js.PubAck, error) { return nil, nil }
	pool, err := pgxpool.New(t.Context(), "postgres://127.0.0.1:1/invitations?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	t.Run("pre_canceled", func(t *testing.T) {
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if err := Run(canceled, pool, noop); !errors.Is(err, context.Canceled) {
			t.Fatalf("Run pre-canceled = %v, want context.Canceled", err)
		}
	})
	t.Run("nil_inputs", func(t *testing.T) {
		if err := Run(t.Context(), nil, nil); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("Run nil pool and publish = %v, want jobs.ErrRegistry", err)
		}
		if err := Run(t.Context(), nil, noop); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("Run nil pool = %v, want jobs.ErrRegistry", err)
		}
		if err := Run(t.Context(), pool, nil); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("Run nil publish = %v, want jobs.ErrRegistry", err)
		}
	})
}
