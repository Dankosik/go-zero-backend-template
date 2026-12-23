package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx"

	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"
)

const reconcileAccessSQL = `SELECT NOT pg_is_in_recovery()
	AND NOT current_setting('transaction_read_only')::boolean
	AND has_table_privilege('app.inbox', 'SELECT')
	AND has_table_privilege('app.inbox_quarantine', 'SELECT')
	AND has_table_privilege('app.inbox_quarantine', 'INSERT')
	AND has_column_privilege('app.inbox_quarantine', 'last_seen_at', 'UPDATE')
	AND has_column_privilege('app.inbox_quarantine', 'attempt_count', 'UPDATE')
	AND has_table_privilege('app.inbox_subscription', 'SELECT')
	AND has_table_privilege('app.inbox_subscription', 'INSERT')
	AND has_column_privilege('app.inbox_subscription', 'through_sequence', 'UPDATE')
	AND has_column_privilege('app.inbox_subscription', 'pending_sequences', 'UPDATE')
	AND has_column_privilege('app.inbox_subscription', 'earliest_deadline', 'UPDATE')
	AND has_column_privilege('app.inbox_subscription', 'completed_at', 'UPDATE')
	AND has_column_privilege('app.inbox_subscription', 'duration_ms', 'UPDATE')
	AND has_column_privilege('app.inbox_subscription', 'pass_count', 'UPDATE')
	AND has_table_privilege('app.inbox_reconcile_gaps', 'SELECT')
	AND has_column_privilege('app.inbox_reconcile_gaps', 'logical_consumer', 'INSERT')
	AND has_column_privilege('app.inbox_reconcile_gaps', 'stream_generation', 'INSERT')
	AND has_column_privilege('app.inbox_reconcile_gaps', 'from_sequence', 'INSERT')
	AND has_column_privilege('app.inbox_reconcile_gaps', 'to_sequence', 'INSERT')
	AND has_column_privilege('app.inbox_reconcile_gaps', 'reason', 'INSERT')`

var errAccess = errors.New("mail_reconcile_access_failed")

type config struct {
	Postgres        postgres.Config  `yaml:"Postgres"`
	JetStream       jetstream.Config `yaml:"JetStream"`
	LogicalConsumer string           `yaml:"LogicalConsumer"`
	Durable         string           `yaml:"Durable"`
	Generation      string           `yaml:"Generation"`
}

func checkReconcileAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return errAccess
	}
	var ok bool
	if err := pool.QueryRow(ctx, reconcileAccessSQL).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return errAccess
	}
	return nil
}

func main() {
	logx.SetWriter(logx.NewWriter(os.Stderr))
	file := flag.String("f", "examples/invitations/events/mail/cmd/inbox-reconcile/reconcile.yaml", "recovery configuration")
	register := flag.Bool("init", false, "register the subscription before scanning")
	start := flag.Uint64("start", 0, "inclusive sequence for registration")
	window := flag.Duration("window", 10*time.Second, "ordinary processing grace")
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "verify subscription, registration and processing grace")
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	report, err := run(ctx, *file, *register, *start, *window)
	stop()
	if err != nil {
		switch {
		case errors.Is(err, reconcile.ErrGeneration):
			fmt.Fprintln(os.Stderr, "source history changed, fence recovery and verify the generation")
		case errors.Is(err, reconcile.ErrSubscription):
			fmt.Fprintln(os.Stderr, "verify subscription, registration and processing grace")
		case errors.Is(err, errAccess):
			fmt.Fprintln(os.Stderr, errAccess.Error())
		default:
			fmt.Fprintln(os.Stderr, "reconciliation incomplete, check dependencies and inspect coverage before retry")
		}
		os.Exit(1)
	}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		os.Exit(1)
	}
}

func run(parent context.Context, file string, register bool, start uint64, window time.Duration) (report reconcile.Report, err error) {
	var cfg config
	if file == "" || register != (start > 0) || window < 0 || recovery.Load(file, &cfg) != nil ||
		cfg.LogicalConsumer == "" || strings.TrimSpace(cfg.LogicalConsumer) != cfg.LogicalConsumer ||
		cfg.Durable == "" || strings.TrimSpace(cfg.Durable) != cfg.Durable ||
		cfg.Generation == "" || strings.TrimSpace(cfg.Generation) != cfg.Generation {
		return report, reconcile.ErrSubscription
	}
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "mail", cfg.Postgres)
	if err != nil {
		return report, err
	}
	defer pool.Close()
	if err := checkReconcileAccess(ctx, pool); err != nil {
		return report, err
	}
	client, err := jetstream.Open(ctx, cfg.JetStream)
	if err != nil {
		return report, err
	}
	defer func() {
		drain, done := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer done()
		err = errors.Join(err, client.Drain(drain))
	}()
	sub := reconcile.Subscription{
		LogicalConsumer: cfg.LogicalConsumer,
		Stream:          contract.Stream,
		Generation:      cfg.Generation,
		Filter:          contract.Created.Subject,
		Durable:         cfg.Durable,
	}
	if register {
		if err := sub.Register(ctx, pool, client.JS, start, window); err != nil {
			return report, err
		}
	}
	return sub.Scan(ctx, pool, client.JS, window)
}
