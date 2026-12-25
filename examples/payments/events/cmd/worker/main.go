package main

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/examples/payments/httpprovider"
	"example.com/backend/examples/payments/provider"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

type Config struct {
	Postgres                 postgres.Config     `yaml:"Postgres"`
	Provider                 httpprovider.Config `yaml:"Provider"`
	Telemetry                *telemetry.Config   `yaml:"Telemetry"`
	DispatchSettleWaitMillis int64               `yaml:"DispatchSettleWaitMillis"`
	MaxDispatchAttempts      int64               `yaml:"MaxDispatchAttempts"`
}

func prepareSagaPayment(_ context.Context, _ pgx.Tx, p payworker.Payment) (payworker.Prepared, error) {
	if p.OrderID == "" {
		return payworker.Prepared{}, river.JobCancel(payenqueue.ErrReconciliationRequired)
	}
	if p.PaymentToken == "" {
		return payworker.DeclineBeforeSend("payment_token_missing"), nil
	}
	return payworker.Ready(p.PaymentToken), nil
}

func runWithConfig(ctx context.Context, pool *pgxpool.Pool, cfg Config) error {
	settleWait, ok := payworker.ParseDispatchConfig(cfg.DispatchSettleWaitMillis, cfg.MaxDispatchAttempts)
	if !ok {
		return jobs.ErrConfig
	}
	client, err := httpprovider.New(cfg.Provider)
	if err != nil {
		return err
	}
	defer client.CloseIdleConnections()
	if !provider.ValidNameForOutcome(client.Capabilities().ProviderName) {
		return jobs.ErrConfig
	}
	onSettled, err := outcome.NewOnSettledTx()
	if err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = payworker.CheckAccess(startup, pool)
	if err == nil {
		err = outcome.CheckAccess(startup, pool)
	}
	cancel()
	if err != nil {
		return err
	}
	r := jobregistry.PaymentWorker(cfg.Provider.WorkerLimit(), &payworker.Worker{
		Pool:                pool,
		Provider:            client,
		PrepareTx:           prepareSagaPayment,
		OnSettledTx:         onSettled,
		CallTimeout:         client.Timeout(),
		DispatchSettleWait:  settleWait,
		MaxDispatchAttempts: cfg.MaxDispatchAttempts,
	})
	return jobs.Run(ctx, pool, r)
}

func main() {
	jobs.Command[Config]{
		Owner:        "payments",
		ConfigFile:   "examples/payments/events/cmd/worker/worker.yaml",
		ShutdownWait: payworker.DefaultShutdown,
		Postgres:     func(c *Config) postgres.Config { return c.Postgres },
		Telemetry:    func(c *Config) *telemetry.Config { return c.Telemetry },
		Run:          runWithConfig,
	}.Main()
}
