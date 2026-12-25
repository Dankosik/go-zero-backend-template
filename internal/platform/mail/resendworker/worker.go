// Package resendworker wires local-database transactional mail workers with the Resend adapter.
package resendworker

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resend"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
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

func (l Local) valid() bool {
	return l.CheckAccess != nil && l.PrepareTx != nil
}

// Main runs the standard jobs.Command entry point for a local mail worker.
func (l Local) Main(owner, configFile string) {
	var run func(context.Context, *pgxpool.Pool, Config) error
	if l.valid() {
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
	if !l.valid() {
		return jobs.ErrRegistry
	}
	maxWorkers, err := mailworker.ResolveWorkerCount(cfg.MaxWorkers)
	if err != nil {
		return err
	}
	sender, err := resend.New(cfg.Mail)
	if err != nil {
		return fmt.Errorf("%w: %w", jobs.ErrConfig, err)
	}
	defer sender.CloseIdleConnections()
	return l.Run(ctx, pool, sender, maxWorkers, sender.Timeout())
}

// Run validates worker wiring, checks database privileges, and runs River until ctx cancels.
func (l Local) Run(ctx context.Context, pool *pgxpool.Pool, sender mailworker.Sender, maxWorkers int, sendTimeout time.Duration) error {
	if !l.valid() {
		return jobs.ErrRegistry
	}
	w := &mailworker.Worker{
		Pool:        pool,
		Sender:      sender,
		PrepareTx:   l.PrepareTx,
		SendTimeout: sendTimeout,
	}
	return mailworker.Run(ctx, w, maxWorkers, l.CheckAccess)
}
