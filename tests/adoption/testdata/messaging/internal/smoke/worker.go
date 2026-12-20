//go:build smoke

package smoke

import (
	"context"
	"os"
	"testing"
	"time"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/conf"
)

func Check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func Worker(t *testing.T, owner, observer string) (context.Context, *pgxpool.Pool, *jetstream.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	t.Cleanup(cancel)
	var cfg struct {
		Postgres  postgres.Config
		JetStream jetstream.Config
	}
	Check(t, conf.Load("/config/service.yaml", &cfg))
	pool, err := postgres.NewWorkerPool(ctx, owner, cfg.Postgres)
	Check(t, err)
	t.Cleanup(pool.Close)
	if os.Getenv("SMOKE_MODE") == "stopped" {
		return ctx, pool, nil
	}
	if observer != "" {
		cfg.JetStream = jetstream.Config{URL: cfg.JetStream.URL, CAFile: "/observer/ca.pem", CertFile: "/observer/" + observer + ".pem", KeyFile: "/observer/" + observer + ".key", InboxPrefix: "_INBOX." + observer}
	}
	client, err := jetstream.Open(ctx, cfg.JetStream)
	Check(t, err)
	t.Cleanup(client.Conn.Close)
	return ctx, pool, client
}
