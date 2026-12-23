package redrive

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"
	"example.com/backend/internal/platform/runtime/safelog"
)

type config struct {
	Postgres postgres.Config `yaml:"Postgres"`
	Approval struct {
		ID         string  `yaml:"ID"`
		Actor      string  `yaml:"Actor"`
		Consumer   string  `yaml:"Consumer"`
		CaseID     string  `yaml:"CaseID"`
		Action     string  `yaml:"Action"`
		Reason     string  `yaml:"Reason"`
		Budget     *int64  `yaml:"Budget"`
		AttemptID  *string `yaml:"AttemptID"`
		Dependents *string `yaml:"Dependents"`
	} `yaml:"Approval"`
}

func Main(owner string, handler Handler) {
	safelog.InstallStderr()
	flags := flag.NewFlagSet("inbox-redrive", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "", "operator-approved recovery configuration")
	if flags.Parse(os.Args[1:]) != nil || flags.NArg() != 0 || strings.TrimSpace(*file) == "" {
		fmt.Fprintln(os.Stderr, ErrDenied)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	report, err := runCommand(ctx, owner, *file, handler)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, publicError(err))
		os.Exit(1)
	}
	raw, err := json.Marshal(report)
	if err != nil {
		fmt.Fprintln(os.Stderr, ErrUnavailable)
		os.Exit(1)
	}
	if _, err := os.Stdout.Write(append(raw, '\n')); err != nil {
		fmt.Fprintln(os.Stderr, ErrUnavailable)
		os.Exit(1)
	}
}

func runCommand(parent context.Context, owner, file string, handler Handler) (Report, error) {
	var c config
	if recovery.Load(file, &c) != nil {
		return Report{}, ErrDenied
	}
	a := c.Approval
	if a.Budget == nil || a.AttemptID == nil || a.Dependents == nil {
		return Report{}, ErrDenied
	}
	approval := Approval{
		ID: a.ID, Actor: a.Actor, Consumer: a.Consumer, CaseID: a.CaseID, Action: a.Action, Reason: a.Reason,
		Budget: *a.Budget, AttemptID: *a.AttemptID, Dependents: *a.Dependents,
	}
	if err := approval.Validate(); err != nil {
		return Report{}, err
	}
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, owner, c.Postgres)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	defer pool.Close()
	return Run(ctx, pool, approval, handler)
}

func publicError(err error) error {
	switch {
	case errors.Is(err, ErrDenied):
		return ErrDenied
	case errors.Is(err, ErrRolledBack):
		return ErrRolledBack
	case errors.Is(err, inbox.ErrUncertain):
		return inbox.ErrUncertain
	default:
		return ErrUnavailable
	}
}
