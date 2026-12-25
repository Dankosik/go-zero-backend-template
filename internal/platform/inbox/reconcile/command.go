package reconcile

import (
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"
	"example.com/backend/internal/platform/runtime/correlation"
)

const reconcileAccessSQL = `SELECT NOT pg_is_in_recovery()
	AND NOT current_setting('transaction_read_only')::boolean
	AND has_schema_privilege('app', 'USAGE')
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

var ErrAccess = errors.New("inbox_reconcile_access_failed")

type CommandConfig struct {
	Postgres        postgres.Config  `yaml:"Postgres"`
	JetStream       jetstream.Config `yaml:"JetStream"`
	LogicalConsumer string           `yaml:"LogicalConsumer"`
	Durable         string           `yaml:"Durable"`
	Generation      string           `yaml:"Generation"`
}

type Command struct {
	Owner                    string
	Stream                   string
	Filter                   string
	DefaultFile              string
	AccessError              error
	AllowHistoricalScanNames bool
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	err := inbox.CheckAccess(ctx, pool, reconcileAccessSQL)
	if errors.Is(err, inbox.ErrAccess) {
		return ErrAccess
	}
	return err
}

func (c Command) checkPool(ctx context.Context, pool *pgxpool.Pool) error {
	err := CheckAccess(ctx, pool)
	if errors.Is(err, ErrAccess) && c.AccessError != nil {
		return c.AccessError
	}
	return err
}

type RunOptions struct {
	ConfigFile    string
	RegisterStart uint64
	Window        time.Duration
}

func RunCommand(parent context.Context, cmd Command, opts RunOptions) (report Report, err error) {
	if opts.ConfigFile == "" || opts.Window < 0 {
		return report, ErrSubscription
	}
	var cfg CommandConfig
	if recovery.Load(opts.ConfigFile, &cfg) != nil || !validCommandConfig(cfg, cmd.AllowHistoricalScanNames && opts.RegisterStart == 0) {
		return report, ErrSubscription
	}
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, cmd.Owner, cfg.Postgres)
	if err != nil {
		return report, err
	}
	defer pool.Close()
	if err := cmd.checkPool(ctx, pool); err != nil {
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
		if err != nil {
			report = Report{}
		}
	}()
	sub := Subscription{
		LogicalConsumer: cfg.LogicalConsumer,
		Stream:          cmd.Stream,
		Generation:      cfg.Generation,
		Filter:          cmd.Filter,
		Durable:         cfg.Durable,
	}
	if opts.RegisterStart > 0 {
		if err := sub.Register(ctx, pool, client.JS, opts.RegisterStart, opts.Window); err != nil {
			return report, err
		}
	}
	return sub.Scan(ctx, pool, client.JS, opts.Window)
}

func Execute(ctx context.Context, args []string, stdout, stderr io.Writer, cmd Command) int {
	if stdout == nil {
		stdout = os.Stdout
	}
	if stderr == nil {
		stderr = os.Stderr
	}
	flags := flag.NewFlagSet("inbox-reconcile", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := cmd.DefaultFile
	var sawFile bool
	flags.Func("f", "recovery configuration", func(value string) error {
		if sawFile || strings.TrimSpace(value) == "" {
			return ErrSubscription
		}
		sawFile = true
		file = value
		return nil
	})
	register := flags.Bool("init", false, "register the subscription before scanning")
	start := flags.Uint64("start", 0, "inclusive sequence for registration")
	window := flags.Duration("window", 10*time.Second, "ordinary processing grace")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || *register != (*start > 0) {
		_, _ = fmt.Fprintln(stderr, "verify subscription, registration and processing grace")
		return 1
	}
	report, err := RunCommand(ctx, cmd, RunOptions{
		ConfigFile:    file,
		RegisterStart: *start,
		Window:        *window,
	})
	if err != nil {
		switch {
		case errors.Is(err, ErrGeneration):
			_, _ = fmt.Fprintln(stderr, "source history changed, fence recovery and verify the generation")
		case errors.Is(err, ErrSubscription):
			_, _ = fmt.Fprintln(stderr, "verify subscription, registration and processing grace")
		case cmd.AccessError != nil && errors.Is(err, cmd.AccessError):
			_, _ = fmt.Fprintln(stderr, cmd.AccessError.Error())
		case errors.Is(err, ErrAccess):
			_, _ = fmt.Fprintln(stderr, ErrAccess.Error())
		default:
			_, _ = fmt.Fprintln(stderr, "reconciliation incomplete, check dependencies and inspect coverage before retry")
		}
		return 1
	}
	encoded, err := json.Marshal(report)
	if err != nil {
		return 1
	}
	if _, err := stdout.Write(append(encoded, '\n')); err != nil {
		return 1
	}
	return 0
}

func Main(cmd Command) {
	slog.SetDefault(correlation.NewLogger(os.Stderr))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := Execute(ctx, os.Args[1:], os.Stdout, os.Stderr, cmd)
	stop()
	os.Exit(code)
}

func validCommandConfig(cfg CommandConfig, allowHistorical bool) bool {
	for _, name := range []string{cfg.LogicalConsumer, cfg.Durable, cfg.Generation} {
		if strings.TrimSpace(name) == "" {
			return false
		}
		if !allowHistorical && !inbox.ValidSubscriptionName(name) {
			return false
		}
	}
	return true
}
