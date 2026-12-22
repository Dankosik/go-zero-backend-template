package redrive

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"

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

func Main(owner string, handler Handler) {
	logx.SetWriter(logx.NewWriter(os.Stderr))
	file := flag.String("f", "", "operator-approved recovery configuration")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := runCommand(ctx, owner, *file, handler)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runCommand(parent context.Context, owner, file string, handler Handler) error {
	var c config
	if flag.NArg() != 0 || file == "" || recovery.Load(file, &c) != nil {
		return ErrDenied
	}
	a := c.Approval
	if a.Budget == nil || a.AttemptID == nil || a.Dependents == nil {
		return ErrDenied
	}
	approval := Approval{
		ID: a.ID, Actor: a.Actor, Consumer: a.Consumer, CaseID: a.CaseID, Action: a.Action, Reason: a.Reason,
		Budget: *a.Budget, AttemptID: *a.AttemptID, Dependents: *a.Dependents,
	}
	if err := approval.Validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, owner, c.Postgres)
	if err != nil {
		return ErrUnavailable
	}
	defer pool.Close()
	report, err := Run(ctx, pool, approval, handler)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		return ErrUnavailable
	}
	return nil
}
