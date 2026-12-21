package jobs

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

type postgresOnlyConfig struct {
	Postgres postgres.Config
}

func Main(owner, configFile string, run func(context.Context, *pgxpool.Pool) error) {
	MainWith(owner, configFile, 4*time.Second,
		func(c *postgresOnlyConfig) postgres.Config { return c.Postgres },
		func(ctx context.Context, pool *pgxpool.Pool, _ postgresOnlyConfig) error { return run(ctx, pool) })
}

func MainWith[C any](owner, configFile string, shutdownWait time.Duration,
	pg func(*C) postgres.Config,
	run func(context.Context, *pgxpool.Pool, C) error,
) {
	if shutdownWait <= 0 {
		shutdownWait = 4 * time.Second
	}
	ctx, stop := local.WorkerContext(shutdownWait)
	defer stop()
	file := flag.String("f", configFile, "worker configuration")
	flag.Parse()
	if err := serveWith(ctx, owner, *file, pg, run); err != nil {
		reason := StartupReason(err)
		if errors.Is(err, ErrConfig) || errors.Is(err, postgres.ErrConfig) {
			reason = ErrConfig.Error()
		}
		fmt.Fprintln(os.Stderr, owner, "jobs failed", reason)
		os.Exit(1)
	}
}

func serveWith[C any](ctx context.Context, owner, file string,
	pg func(*C) postgres.Config,
	run func(context.Context, *pgxpool.Pool, C) error,
) error {
	defer local.StartWorkerTrace(owner + "-jobs")()
	if pg == nil || run == nil {
		return ErrRegistry
	}
	var c C
	if err := local.Load(file, &c); err != nil {
		return ErrConfig
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	pool, err := postgres.NewWorkerPool(startup, owner, pg(&c))
	cancel()
	if err != nil {
		return err
	}
	defer pool.Close()
	err = run(ctx, pool, c)
	if errors.Is(err, ErrDrainTimeout) {
		fmt.Fprintln(os.Stderr, ErrDrainTimeout)
		os.Exit(1)
	}
	return err
}
