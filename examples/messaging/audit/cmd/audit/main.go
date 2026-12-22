package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"

	"example.com/backend/examples/messaging/audit/internal/consumer"
	"example.com/backend/examples/messaging/internal/drafted"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

type config struct {
	Postgres        postgres.Config
	JetStream       jetstream.Config
	LogicalConsumer string
	Durable         string
	Generation      string
}

func main() {
	os.Exit(runMain())
}

func runMain() int {
	ctx, stop := local.WorkerContext(4 * time.Second)
	defer stop()
	wrapped := proc.AddWrapUpListener(func() {
		logx.Info("audit_stopping")
	})
	select {
	case <-proc.Done():
		return 0
	default:
	}
	file := flag.String("f", "examples/messaging/audit/etc/audit.yaml", "subscriber configuration")
	flag.Parse()
	err := run(ctx, *file)
	if ctx.Err() != nil {
		wrapped()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "audit failed, check configuration, dependencies and shutdown")
		return 1
	}
	logx.Info("audit_drained")
	return 0
}

func run(ctx context.Context, file string) (err error) {
	defer local.StartWorkerTrace("audit")()
	var c config
	if local.Load(file, &c) != nil || c.LogicalConsumer == "" || c.Durable == "" || c.Generation == "" {
		return errors.New("invalid audit configuration")
	}
	startup, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(startup, "audit", c.Postgres)
	if err != nil {
		return err
	}
	defer pool.Close()
	subscriber, err := inbox.NewSubscriber(startup, pool)
	if err != nil {
		return err
	}
	var ready bool
	err = pool.QueryRow(startup, `SELECT has_table_privilege('app.audit_entry', 'INSERT')`).Scan(&ready)
	if err != nil || !ready {
		return errors.New("audit schema unavailable")
	}
	client, err := jetstream.Open(startup, c.JetStream)
	if err != nil {
		return err
	}
	defer func() {
		drain, done := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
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
	return subscriber.Run(ctx, sub, c.LogicalConsumer, c.Generation, consumer.Apply)
}
