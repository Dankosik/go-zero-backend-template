//go:build unix

package postgres_test

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
)

func TestConstructorsRejectFIFOCAFileWithoutBlocking(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	fifo := filepath.Join(t.TempDir(), "ca.fifo")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.CAFile = fifo
	type result struct {
		name string
		pool *pgxpool.Pool
		err  error
	}
	done := make(chan []result, 1)
	go func() {
		appCfg := cfg
		appCfg.User = cfg.Database + "_app"
		appPool, appErr := postgres.NewPool(ctx, cfg.Database, appCfg)

		workerCfg := cfg
		workerCfg.User = cfg.Database + "_worker"
		workerPool, workerErr := postgres.NewWorkerPool(ctx, cfg.Database, workerCfg)

		migCfg := cfg
		migCfg.User = cfg.Database + "_migrator"
		migPool, migErr := postgres.NewMigrationPool(ctx, cfg.Database, migCfg)

		done <- []result{
			{name: "NewPool", pool: appPool, err: appErr},
			{name: "NewWorkerPool", pool: workerPool, err: workerErr},
			{name: "NewMigrationPool", pool: migPool, err: migErr},
		}
	}()
	select {
	case results := <-done:
		for _, res := range results {
			if res.pool != nil {
				res.pool.Close()
			}
			if res.pool != nil || !errors.Is(res.err, postgres.ErrConfig) {
				t.Errorf("%s returned handle=%t, error=%v, want nil and %v", res.name, res.pool != nil, res.err, postgres.ErrConfig)
			}
		}
	case <-time.After(time.Second):
		t.Fatal("constructor blocked on FIFO CAFile")
	}
}

func TestNewPoolIgnoresAmbientHomeRootCertFIFO(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	home := t.TempDir()
	pgDir := filepath.Join(home, ".postgresql")
	if err := os.MkdirAll(pgDir, 0o700); err != nil {
		t.Fatal(err)
	}
	fifo := filepath.Join(pgDir, "root.crt")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", home)
	type result struct {
		pool *pgxpool.Pool
		err  error
	}
	done := make(chan result, 1)
	go func() {
		pool, err := postgres.NewPool(ctx, cfg.Database, cfg)
		done <- result{pool: pool, err: err}
	}()
	select {
	case res := <-done:
		if res.pool != nil {
			res.pool.Close()
		}
		if res.err != nil {
			t.Fatalf("NewPool failed with ambient FIFO root.crt: %v", res.err)
		}
	case <-time.After(time.Second):
		t.Fatal("NewPool blocked on ambient $HOME/.postgresql/root.crt FIFO")
	}
}
