package jobs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
)

func TestServeWithRejectsInvalidConfigAndNilHooks(t *testing.T) {
	type custom struct {
		Postgres postgres.Config
		Extra    string
	}
	if err := serveWith[custom](t.Context(), "test", "missing.yaml", nil, nil); !errors.Is(err, ErrRegistry) {
		t.Fatalf("nil hooks returned %v", err)
	}
	file := filepath.Join(t.TempDir(), "worker.yaml")
	if err := os.WriteFile(file, []byte("Postgres:\n  Address: 127.0.0.1:5432\nUnknown: value\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := serveWith(t.Context(), "test", file,
		func(c *custom) postgres.Config { return c.Postgres },
		func(ctx context.Context, _ *pgxpool.Pool, _ custom) error { return nil },
	)
	if !errors.Is(err, ErrConfig) {
		t.Fatalf("unknown YAML field returned %v, want ErrConfig", err)
	}
}
