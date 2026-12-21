package identitytest

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func Pool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("P15_DATABASE_URL")
	if dsn == "" {
		t.Fatal("set P15_DATABASE_URL to run PostgreSQL authentication tests")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid P15_DATABASE_URL")
	}
	schema := "auth_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal("create authentication pool")
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create authentication test schema (%T)", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop %s (%T)", schema, err)
		}
	})
	return pool
}

func ReadSQL(t testing.TB, path string) string {
	t.Helper()
	root, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(root, "go.mod")); err == nil {
			break
		}
		if root == filepath.Dir(root) {
			t.Fatal("cannot locate module root")
		}
		root = filepath.Dir(root)
	}
	sql, err := os.ReadFile(filepath.Join(root, path))
	if err != nil {
		t.Fatal(err)
	}
	return string(sql)
}

func Apply(t testing.TB, pool *pgxpool.Pool, paths ...string) {
	t.Helper()
	for _, path := range paths {
		if _, err := pool.Exec(t.Context(), ReadSQL(t, path)); err != nil {
			t.Fatalf("apply %s: %v", path, err)
		}
	}
}
