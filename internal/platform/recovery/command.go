package recovery

import (
	"context"
	stdjson "encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/safelog"
)

const defaultCommandTimeout = 15 * time.Second

var (
	ErrUsage       = errors.New("recovery_usage_invalid")
	ErrUnavailable = errors.New("recovery_unavailable")
)

type ApprovedRun[C, A, R any] struct {
	Owner    string
	File     string
	Base     func(*C) Config
	Actor    func(A) string
	Validate func(A) error
	Prepare  func(C) (func(context.Context, *pgxpool.Pool, A) (R, error), error)
}

func RunApproved[C, A, R any](ctx context.Context, spec ApprovedRun[C, A, R]) (R, error) {
	var zero R
	if spec.Base == nil || spec.Actor == nil || spec.Validate == nil || spec.Prepare == nil {
		return zero, ErrConfig
	}
	var c C
	if err := Load(spec.File, &c); err != nil {
		return zero, err
	}
	cfg := spec.Base(&c)
	approval, err := LoadApproval(cfg.ApprovalFile, cfg.Operator, spec.Actor, spec.Validate)
	if err != nil {
		return zero, err
	}
	exec, err := spec.Prepare(c)
	if err != nil || exec == nil {
		return zero, ErrUnavailable
	}
	pool, err := postgres.NewWorkerPool(ctx, spec.Owner, cfg.Postgres)
	if err != nil {
		return zero, ErrUnavailable
	}
	defer pool.Close()
	return exec(ctx, pool, approval)
}

type Command[R any] struct {
	Name        string
	Usage       string
	Timeout     time.Duration
	Run         func(ctx context.Context, file string) (R, error)
	PublicError func(error) error
}

func Execute[R any](ctx context.Context, args []string, stdout, stderr io.Writer, cmd Command[R]) int {
	if stdout == nil {
		stdout = os.Stdout
	}
	if stderr == nil {
		stderr = os.Stderr
	}
	name := cmd.Name
	if name == "" {
		name = "recovery"
	}
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var file string
	flags.Func("f", cmd.Usage, func(value string) error {
		if file != "" || strings.TrimSpace(value) == "" {
			return ErrUsage
		}
		file = value
		return nil
	})
	if flags.Parse(args) != nil || flags.NArg() != 0 || file == "" {
		_, _ = fmt.Fprintln(stderr, safeError(cmd.PublicError, ErrUsage))
		return 1
	}
	if cmd.Run == nil || cmd.Timeout < 0 {
		_, _ = fmt.Fprintln(stderr, safeError(cmd.PublicError, ErrUnavailable))
		return 1
	}
	timeout := cmd.Timeout
	if timeout == 0 {
		timeout = defaultCommandTimeout
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	report, err := cmd.Run(runCtx, file)
	cancel()
	if err != nil {
		_, _ = fmt.Fprintln(stderr, safeError(cmd.PublicError, err))
		return 1
	}
	raw, err := stdjson.Marshal(report)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, safeError(cmd.PublicError, ErrUnavailable))
		return 1
	}
	if _, err := stdout.Write(append(raw, '\n')); err != nil {
		_, _ = fmt.Fprintln(stderr, safeError(cmd.PublicError, ErrUnavailable))
		return 1
	}
	return 0
}

func Main[R any](cmd Command[R]) {
	safelog.InstallStderr()
	parent, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := Execute(parent, os.Args[1:], os.Stdout, os.Stderr, cmd)
	stop()
	if code != 0 {
		os.Exit(code)
	}
}

func safeError(fn func(error) error, err error) error {
	if fn != nil {
		if pub := fn(err); pub != nil {
			return pub
		}
	}
	return ErrUnavailable
}
