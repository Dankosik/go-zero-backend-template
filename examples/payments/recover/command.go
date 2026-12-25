package payrecover

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"
)

type Config struct {
	Postgres     postgres.Config `yaml:"Postgres"`
	Operator     string          `yaml:"Operator"`
	ApprovalFile string          `yaml:"ApprovalFile"`
}

func LoadApproval(path, operator string) (Approval, error) {
	a, err := recovery.LoadApproval(path, operator, func(a Approval) string { return a.Actor }, Approval.Validate)
	if errors.Is(err, recovery.ErrApproval) {
		return Approval{}, ErrDenied
	}
	return a, err
}

func RunFile[C any](
	ctx context.Context,
	owner, file string,
	base func(*C) Config,
	build func(C) (Handler, error),
) (Report, error) {
	if base == nil || build == nil {
		return Report{}, ErrDenied
	}
	report, err := recovery.RunApproved(ctx, recovery.ApprovedRun[C, Approval, Report]{
		Owner:    owner,
		File:     file,
		Base:     func(c *C) recovery.Config { return recovery.Config(base(c)) },
		Actor:    func(a Approval) string { return a.Actor },
		Validate: Approval.Validate,
		Prepare: func(c C) (func(context.Context, *pgxpool.Pool, Approval) (Report, error), error) {
			handler, err := build(c)
			if err != nil {
				return nil, err
			}
			return func(ctx context.Context, pool *pgxpool.Pool, approval Approval) (Report, error) {
				if err := CheckAccess(ctx, pool); err != nil {
					return Report{}, ErrUnavailable
				}
				if handler.CheckAccess != nil {
					if err := handler.CheckAccess(ctx, pool); err != nil {
						return Report{}, ErrUnavailable
					}
				}
				return Run(ctx, pool, approval, handler)
			}, nil
		},
	})
	if err != nil {
		return Report{}, mapRecoveryError(err)
	}
	return report, nil
}

func MainWith[C any](
	owner string,
	base func(*C) Config,
	build func(C) (Handler, error),
) {
	recovery.Main(recovery.Command[Report]{
		Name:    "payment-recover",
		Usage:   "operator-approved payment recovery configuration",
		Timeout: 15 * time.Second,
		Run: func(ctx context.Context, file string) (Report, error) {
			return RunFile(ctx, owner, file, base, build)
		},
		PublicError: publicError,
	})
}

func mapRecoveryError(err error) error {
	switch {
	case errors.Is(err, recovery.ErrConfig), errors.Is(err, recovery.ErrApproval), errors.Is(err, recovery.ErrUsage):
		return ErrDenied
	case errors.Is(err, recovery.ErrUnavailable):
		return ErrUnavailable
	default:
		return err
	}
}

func publicError(err error) error {
	switch {
	case errors.Is(err, ErrDenied), errors.Is(err, recovery.ErrConfig), errors.Is(err, recovery.ErrApproval), errors.Is(err, recovery.ErrUsage):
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
