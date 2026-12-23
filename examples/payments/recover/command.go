package payrecover

import (
	"context"
	stdjson "encoding/json"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"
	"example.com/backend/internal/platform/runtime/safelog"
)

type Config struct {
	Postgres     postgres.Config
	Operator     string
	ApprovalFile string
}

func LoadApproval(path, operator string) (Approval, error) {
	if strings.TrimSpace(path) == "" || strings.TrimSpace(operator) == "" {
		return Approval{}, ErrDenied
	}
	f, err := os.Open(path) //nolint:gosec // G304: operator-supplied approval file path
	if err != nil {
		return Approval{}, ErrDenied
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		_ = f.Close()
		return Approval{}, ErrDenied
	}
	var a Approval
	err = json.UnmarshalRead(f, &a, json.RejectUnknownMembers(true))
	if err := errors.Join(err, f.Close()); err != nil {
		return Approval{}, ErrDenied
	}
	if a.Actor != operator {
		return Approval{}, ErrDenied
	}
	if err := a.Validate(); err != nil {
		return Approval{}, err
	}
	return a, nil
}

func RunFile[C any](
	ctx context.Context,
	owner, file string,
	base func(*C) Config,
	build func(C) (Handler, error),
) (Report, error) {
	if base == nil || build == nil || strings.TrimSpace(file) == "" {
		return Report{}, ErrDenied
	}
	var c C
	if err := recovery.Load(file, &c); err != nil {
		return Report{}, ErrDenied
	}
	cfg := base(&c)
	approval, err := LoadApproval(cfg.ApprovalFile, cfg.Operator)
	if err != nil {
		return Report{}, err
	}
	handler, err := build(c)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	pool, err := postgres.NewWorkerPool(ctx, owner, cfg.Postgres)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	defer pool.Close()
	if err := CheckAccess(ctx, pool); err != nil {
		return Report{}, ErrUnavailable
	}
	if handler.CheckAccess != nil {
		if err := handler.CheckAccess(ctx, pool); err != nil {
			return Report{}, ErrUnavailable
		}
	}
	return Run(ctx, pool, approval, handler)
}

func MainWith[C any](
	owner string,
	base func(*C) Config,
	build func(C) (Handler, error),
) {
	safelog.InstallStderr()
	flags := flag.NewFlagSet("payment-recover", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "", "operator-approved payment recovery configuration")
	if flags.Parse(os.Args[1:]) != nil || flags.NArg() != 0 || strings.TrimSpace(*file) == "" {
		fmt.Fprintln(os.Stderr, ErrDenied)
		os.Exit(1)
	}
	parent, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	report, err := RunFile(ctx, owner, *file, base, build)
	cancel()
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, publicError(err))
		os.Exit(1)
	}
	raw, err := stdjson.Marshal(report)
	if err != nil {
		fmt.Fprintln(os.Stderr, ErrUnavailable)
		os.Exit(1)
	}
	if _, err := os.Stdout.Write(append(raw, '\n')); err != nil {
		fmt.Fprintln(os.Stderr, ErrUnavailable)
		os.Exit(1)
	}
}

func publicError(err error) error {
	switch {
	case errors.Is(err, ErrDenied):
		return ErrDenied
	case errors.Is(err, ErrIneligible):
		return ErrIneligible
	case errors.Is(err, ErrRunning):
		return ErrRunning
	case errors.Is(err, ErrConflict):
		return ErrConflict
	case errors.Is(err, ErrOutcomeUnknown):
		return ErrOutcomeUnknown
	default:
		return ErrUnavailable
	}
}
