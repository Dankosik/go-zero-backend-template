package redrive

import (
	"context"
	"errors"
	"time"

	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"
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
	recovery.Main(recovery.Command[Report]{
		Name:    "inbox-redrive",
		Usage:   "operator-approved recovery configuration",
		Timeout: 10 * time.Second,
		Run: func(ctx context.Context, file string) (Report, error) {
			return runCommand(ctx, owner, file, handler)
		},
		PublicError: publicError,
	})
}

func runCommand(ctx context.Context, owner, file string, handler Handler) (Report, error) {
	var c config
	if recovery.Load(file, &c) != nil {
		return Report{}, ErrDenied
	}
	a := c.Approval
	if a.Budget == nil || a.AttemptID == nil || a.Dependents == nil {
		return Report{}, ErrDenied
	}
	approval := Approval{
		ID: a.ID, Actor: a.Actor, Consumer: a.Consumer, CaseID: a.CaseID, Action: Action(a.Action), Reason: a.Reason,
		Budget: *a.Budget, AttemptID: *a.AttemptID, Dependents: *a.Dependents,
	}
	if err := approval.Validate(); err != nil {
		return Report{}, err
	}
	pool, err := postgres.NewWorkerPool(ctx, owner, c.Postgres)
	if err != nil {
		return Report{}, ErrUnavailable
	}
	defer pool.Close()
	return Run(ctx, pool, approval, handler)
}

func publicError(err error) error {
	switch {
	case errors.Is(err, ErrDenied), errors.Is(err, recovery.ErrConfig), errors.Is(err, recovery.ErrUsage):
		return ErrDenied
	case errors.Is(err, ErrRolledBack):
		return ErrRolledBack
	case errors.Is(err, inbox.ErrUncertain):
		return inbox.ErrUncertain
	default:
		return ErrUnavailable
	}
}
