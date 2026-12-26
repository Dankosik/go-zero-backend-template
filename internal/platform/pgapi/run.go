package pgapi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

var ErrCleanupTimeout = errors.New("cleanup_timeout")

type Options struct {
	Owner          string
	ServiceName    string
	StartupTimeout time.Duration
	Postgres       postgres.Config
	Telemetry      *telemetry.Config
}

func Run(ctx context.Context, opts Options, mount func(context.Context, *pgxpool.Pool) (server *web.Server, release func(), err error)) (err error) {
	startup, cancel := context.WithTimeout(ctx, opts.StartupTimeout)
	defer cancel()
	pool, err := postgres.NewPool(startup, opts.Owner, opts.Postgres)
	if err != nil {
		return err
	}

	var (
		tel                  *telemetry.Runtime
		stopMetrics, release func()
	)
	defer func() {
		if errors.Is(err, web.ErrDrainTimeout) {
			fmt.Fprintln(os.Stderr, opts.Owner, "phase=drain_timeout")
			return
		}
		if cleanupErr := cleanup(ctx, opts.Owner, pool, tel, stopMetrics, release); cleanupErr != nil {
			err = errors.Join(err, cleanupErr)
		}
	}()

	var cfg telemetry.Config
	if opts.Telemetry != nil {
		cfg = *opts.Telemetry
	}
	tel, err = telemetry.Start(startup, opts.ServiceName, cfg)
	if err != nil {
		return err
	}
	stopMetrics = postgres.ObservePool(pool, "app")
	server, release, err := mount(startup, pool)
	if err := startup.Err(); err != nil {
		return err
	}
	if err != nil {
		return err
	}
	cancel()

	noticeDone := make(chan struct{})
	stopNotice := context.AfterFunc(ctx, func() {
		defer close(noticeDone)
		fmt.Fprintln(os.Stderr, opts.Owner, "phase=stopping")
	})
	err = server.Serve(ctx)
	if !stopNotice() {
		<-noticeDone
	}
	if err == nil {
		fmt.Fprintf(os.Stderr, "%s phase=users_done acquired=%d\n", opts.Owner, pool.Stat().AcquiredConns())
	}
	return err
}

func cleanup(ctx context.Context, owner string, pool *pgxpool.Pool, tel *telemetry.Runtime, stopMetrics, release func()) error {
	closeCtx, done := context.WithTimeout(context.WithoutCancel(ctx), web.CleanupTimeout)
	defer done()
	if release != nil {
		closed := make(chan struct{})
		go func() {
			release()
			close(closed)
		}()
		select {
		case <-closed:
		case <-closeCtx.Done():
			return ErrCleanupTimeout
		}
		fmt.Fprintln(os.Stderr, owner, "phase=trust_closed")
	}
	if tel != nil {
		deadline, _ := closeCtx.Deadline()
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return ErrCleanupTimeout
		}
		shutdownErr := tel.Shutdown(min(web.CleanupTimeout/2, remaining)) //nolint:contextcheck // detached flush after signal cancellation
		stopMetrics()
		if shutdownErr != nil {
			fmt.Fprintln(os.Stderr, owner, "phase=telemetry_stopped outcome=failed")
		} else {
			fmt.Fprintln(os.Stderr, owner, "phase=telemetry_stopped")
		}
	}
	var err error
	if postgres.ClosePool(closeCtx, pool) != nil {
		fmt.Fprintln(os.Stderr, owner, "phase=postgres_close_timeout")
		err = ErrCleanupTimeout
	} else {
		fmt.Fprintln(os.Stderr, owner, "phase=postgres_closed")
	}
	fmt.Fprintln(os.Stderr, owner, "phase=logger_closing")
	return err
}
