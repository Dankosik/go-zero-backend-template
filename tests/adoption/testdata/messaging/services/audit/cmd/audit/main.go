package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"example.com/backend/internal/platform/inbox"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/adoption/testdata/messaging/internal/drafted"
	"example.com/backend/tests/adoption/testdata/messaging/services/audit/internal/consumer"

	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"
)

type config struct {
	Postgres        postgres.Config
	JetStream       jetstream.Config
	LogicalConsumer string
	Durable         string
	Generation      string
}

func main() {
	ctx, stop := context.WithCancel(context.Background())
	proc.Setup(proc.ShutdownConf{WaitTime: 4 * time.Second})
	wrapped := proc.AddWrapUpListener(func() {
		stop()
		logx.Info("audit_stopping")
	})
	select {
	case <-proc.Done():
		return
	default:
	}
	file := flag.String("f", "services/audit/etc/audit.yaml", "subscriber configuration")
	flag.Parse()
	err := run(ctx, *file)
	if ctx.Err() != nil {
		wrapped()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "audit failed, check configuration, dependencies and shutdown")
		os.Exit(1)
	}
	logx.Info("audit_drained")
}

func run(ctx context.Context, file string) (err error) {
	defer local.StartWorkerTrace("audit")()
	var c config
	if conf.Load(file, &c) != nil || c.LogicalConsumer == "" || c.Durable == "" || c.Generation == "" {
		return errors.New("invalid audit configuration")
	}
	startup, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(startup, "audit", c.Postgres)
	if err != nil {
		return err
	}
	defer pool.Close()
	var ready bool
	err = pool.QueryRow(startup, `SELECT has_table_privilege('app.inbox', 'INSERT')
        AND has_table_privilege('app.inbox', 'SELECT')
        AND has_table_privilege('app.audit_entry', 'INSERT')
        AND has_table_privilege('app.inbox_quarantine', 'INSERT')
        AND has_column_privilege('app.inbox_quarantine', 'attempt_count', 'UPDATE')`).Scan(&ready)
	if err != nil || !ready {
		return errors.New("audit schema unavailable")
	}
	client, err := jetstream.Open(startup, c.JetStream)
	if err != nil {
		return err
	}
	defer func() {
		drain, done := context.WithTimeout(context.Background(), time.Second)
		defer done()
		err = errors.Join(err, client.Drain(drain))
	}()
	sub, err := client.Bind(startup, drafted.Destination, c.Durable, drafted.Subject, inbox.HandlerBudget)
	if err != nil {
		return err
	}
	cancel()
	if ctx.Err() != nil {
		return nil
	}
	logx.Info("audit_ready")
	return inbox.Run(ctx, sub, c.LogicalConsumer, c.Generation, func(work context.Context, d inbox.Delivery) error {
		return inbox.Process(work, pool, d, consumer.Apply)
	})
}
