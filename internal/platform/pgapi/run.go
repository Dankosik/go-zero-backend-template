// Package pgapi runs an HTTP API that owns a PostgreSQL application pool.
// Stateless servers can use web.Server.Serve directly.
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

// Options identifies the database owner and telemetry service. StartupTimeout
// bounds pool setup and mounting. A nil Telemetry disables export.
type Options struct {
	Owner          string
	ServiceName    string
	StartupTimeout time.Duration
	Postgres       postgres.Config
	Telemetry      *telemetry.Config
}

// Run opens the lazy pool and starts process telemetry before calling mount.
// Check application access during mount. Its context is for startup only and
// is canceled before serving. When err is nil, mount must return an initialized
// server ready for Serve. The optional closeTrust transfers trust cleanup to Run
// even when mounting fails.
// Handlers must join their work before returning. On web.ErrDrainTimeout
// dependencies stay live for unfinished handlers and the process must exit.
func Run(ctx context.Context, opts Options, mount func(context.Context, *pgxpool.Pool) (server *web.Server, closeTrust func(), err error)) (err error) {
	startup, cancel := context.WithTimeout(ctx, opts.StartupTimeout)
	defer cancel()
	pool, err := postgres.NewPool(startup, opts.Owner, opts.Postgres)
	if err != nil {
		return err
	}

	var (
		tel                     *telemetry.Runtime
		stopMetrics, closeTrust func()
	)
	defer func() {
		if errors.Is(err, web.ErrDrainTimeout) {
			fmt.Fprintln(os.Stderr, opts.Owner, "phase=drain_timeout")
			return
		}
		if closeTrust != nil {
			closeTrust()
			fmt.Fprintln(os.Stderr, opts.Owner, "phase=trust_closed")
		}
		if tel != nil {
			shutdownErr := tel.Shutdown(web.CleanupTimeout / 2) //nolint:contextcheck // detached flush after signal cancellation
			stopMetrics()
			if shutdownErr != nil {
				fmt.Fprintln(os.Stderr, opts.Owner, "phase=telemetry_stopped outcome=failed")
			} else {
				fmt.Fprintln(os.Stderr, opts.Owner, "phase=telemetry_stopped")
			}
		}
		closeCtx, done := context.WithTimeout(context.WithoutCancel(ctx), web.CleanupTimeout/2)
		defer done()
		if postgres.ClosePool(closeCtx, pool) != nil {
			fmt.Fprintln(os.Stderr, opts.Owner, "phase=postgres_close_timeout")
			err = errors.Join(err, errors.New("postgres_close_timeout"))
		} else {
			fmt.Fprintln(os.Stderr, opts.Owner, "phase=postgres_closed")
		}
		fmt.Fprintln(os.Stderr, opts.Owner, "phase=logger_closing")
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
	server, closeTrust, err := mount(startup, pool)
	if err != nil {
		return err
	}
	if err := startup.Err(); err != nil {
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
