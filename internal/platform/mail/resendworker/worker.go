// Package resendworker wires local-database transactional mail workers with the Resend adapter.
package resendworker

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

const (
	startupAccessTimeout = 5 * time.Second
	defaultMaxWorkers    = 2
	maxWorkersLimit      = 10
)

// Config configures a local-DB mail worker backed by Resend.
type Config struct {
	Postgres   postgres.Config   `yaml:"Postgres"`
	Mail       resend.Config     `yaml:"Mail"`
	MaxWorkers int               `yaml:"MaxWorkers"`
	Telemetry  *telemetry.Config `yaml:"Telemetry"`
}

// Local binds service-specific SQL access and template preparation callbacks.
type Local struct {
	CheckAccess func(context.Context, *pgxpool.Pool) error
	PrepareTx   func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error)
}

// Main runs the standard jobs.Command entry point for a local mail worker.
func (l Local) Main(owner, configFile string) {
	var run func(context.Context, *pgxpool.Pool, Config) error
	if l.CheckAccess != nil && l.PrepareTx != nil {
		run = l.RunWithConfig
	}
	jobs.Command[Config]{
		Owner:      owner,
		ConfigFile: configFile,
		Postgres:   func(c *Config) postgres.Config { return c.Postgres },
		Telemetry:  func(c *Config) *telemetry.Config { return c.Telemetry },
		Run:        run,
	}.Main()
}

// RunWithConfig constructs the Resend adapter from cfg and starts the worker.
func (l Local) RunWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	if l.CheckAccess == nil || l.PrepareTx == nil {
		return jobs.ErrRegistry
	}
	if cfg.MaxWorkers < 0 || cfg.MaxWorkers > maxWorkersLimit {
		return jobs.ErrConfig
	}
	sender, err := resend.New(cfg.Mail)
	if err != nil {
		if errors.Is(err, resend.ErrConfig) {
			return fmt.Errorf("%w: %w", jobs.ErrConfig, err)
		}
		return err
	}
	defer sender.CloseIdleConnections()
	return l.Run(ctx, pool, sender, cmp.Or(cfg.MaxWorkers, defaultMaxWorkers), sender.Timeout())
}

// Run validates worker wiring, checks database privileges, and runs River until ctx cancels.
func (l Local) Run(ctx context.Context, pool *pgxpool.Pool, sender mailworker.Sender, maxWorkers int, sendTimeout time.Duration) error {
	if l.CheckAccess == nil || l.PrepareTx == nil || maxWorkers < 0 {
		return jobs.ErrRegistry
	}
	w := &mailworker.Worker{
		Pool:        pool,
		Sender:      sender,
		PrepareTx:   l.PrepareTx,
		SendTimeout: sendTimeout,
	}
	if err := w.ValidateWorker(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, startupAccessTimeout)
	err := l.CheckAccess(startup, pool)
	if err == nil {
		err = mailworker.CheckAccess(startup, pool)
	}
	cancel()
	if err != nil {
		return cmp.Or(ctx.Err(), err)
	}
	r := jobs.NewRegistry()
	r.SetStopBudget(mailworker.DefaultSoftStop, mailworker.DefaultDrain)
	jobs.Register(r, mailenqueue.Queue, cmp.Or(maxWorkers, 1), w)
	return jobs.Run(ctx, pool, r)
}
