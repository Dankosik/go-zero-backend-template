package jobs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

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
	validFile := filepath.Join(t.TempDir(), "valid.yaml")
	if err := os.WriteFile(validFile, []byte("Postgres:\n  Address: 127.0.0.1:5432\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := serveWith(canceled, "test", validFile,
		func(c *custom) postgres.Config { return c.Postgres },
		func(context.Context, *pgxpool.Pool, custom) error {
			t.Fatal("run entered on pre-canceled context")
			return nil
		},
	); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled serveWith returned %v, want context.Canceled", err)
	}
	expired, expireCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer expireCancel()
	if err := serveWith(expired, "test", validFile,
		func(c *custom) postgres.Config { return c.Postgres },
		func(context.Context, *pgxpool.Pool, custom) error {
			t.Fatal("run entered on pre-expired context")
			return nil
		},
	); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pre-expired serveWith returned %v, want context.DeadlineExceeded", err)
	}
}
