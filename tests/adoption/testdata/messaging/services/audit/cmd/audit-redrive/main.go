package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/internal/platform/local/recovery"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/adoption/testdata/messaging/services/audit/internal/consumer"

	"github.com/zeromicro/go-zero/core/logx"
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

func main() {
	logx.SetWriter(logx.NewWriter(os.Stderr))
	file := flag.String("f", "", "operator-approved recovery configuration")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, *file)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(parent context.Context, file string) error {
	var c config
	if flag.NArg() != 0 || file == "" || recovery.Load(file, &c) != nil {
		return redrive.ErrDenied
	}
	a := c.Approval
	if a.Budget == nil || a.AttemptID == nil || a.Dependents == nil {
		return redrive.ErrDenied
	}
	approval := redrive.Approval{
		ID: a.ID, Actor: a.Actor, Consumer: a.Consumer, CaseID: a.CaseID, Action: a.Action, Reason: a.Reason,
		Budget: *a.Budget, AttemptID: *a.AttemptID, Dependents: *a.Dependents,
	}
	if err := approval.Validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "audit", c.Postgres)
	if err != nil {
		return redrive.ErrUnavailable
	}
	defer pool.Close()
	report, err := redrive.Run(ctx, pool, approval, redrive.Handler{Apply: consumer.Apply, Match: consumer.Match})
	if err != nil {
		return err
	}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		return redrive.ErrUnavailable
	}
	return nil
}
