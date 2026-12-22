package svc

import (
	"context"
	"errors"
	"time"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"

	"github.com/jackc/pgx/v5"
)

var errQuery = errors.New("invitation query failed")

func commandResult(ctx context.Context, err error) (error, string) {
	kind, cause := postgres.Classify(ctx, err)
	switch kind {
	case postgres.Canceled:
		return context.Canceled, cause
	case postgres.Timeout:
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return errors.Join(ErrDependencyTimeout, context.DeadlineExceeded), cause
		}
		return ErrDependencyTimeout, cause
	case postgres.Unavailable:
		return ErrDependencyUnavailable, cause
	case postgres.Target:
		return postgres.ErrTarget, cause
	}
	switch {
	case err == nil:
		return nil, cause
	case errors.Is(err, idempotency.ErrUnresolved):
		return idempotency.ErrUnresolved, "unresolved"
	case errors.Is(err, idempotency.ErrMismatch):
		return idempotency.ErrMismatch, "mismatch"
	case errors.Is(err, ErrReplayDenied):
		return ErrReplayDenied, "replay_denied"
	case errors.Is(err, ErrForbidden):
		return ErrForbidden, "denied"
	case errors.Is(err, ErrNotFound), errors.Is(err, pgx.ErrNoRows):
		return ErrNotFound, "not_found"
	case errors.Is(err, ErrSourceTimeout):
		return ErrSourceTimeout, "deadline"
	case errors.Is(err, ErrSourceUnavailable):
		return ErrSourceUnavailable, "source"
	}
	return errQuery, cause
}

func (inv Invitations) classifyAndObserve(ctx context.Context, phase string, start time.Time, err error) error {
	result, cause := commandResult(ctx, err)
	inv.observe(ctx, phase, time.Since(start), result, cause)
	return result
}

func (inv Invitations) writeResult(ctx context.Context, phase string, start time.Time, err error) error {
	if phase == "commit" || phase == "rollback" {
		_, cause := postgres.Classify(ctx, err)
		inv.observe(ctx, phase, time.Since(start), err, cause)
		return err
	}
	if err != nil {
		return inv.classifyAndObserve(ctx, phase, start, err)
	}
	if phase == "write" {
		inv.observe(ctx, phase, time.Since(start), nil, "none")
	}
	return nil
}

func OperationOutcome(err error) string {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		return string(idempotency.OutcomeUnknown)
	case errors.Is(err, idempotency.ErrMismatch):
		return string(idempotency.OutcomeMismatch)
	case errors.Is(err, ErrInProgress):
		return string(idempotency.OutcomeInProgress)
	case errors.Is(err, ErrReplayDenied), errors.Is(err, ErrForbidden):
		return string(idempotency.OutcomeDenied)
	case errors.Is(err, postgres.ErrCommitAborted):
		return string(idempotency.OutcomeAborted)
	case errors.Is(err, ErrDependencyTimeout), errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, ErrDependencyUnavailable):
		return "unavailable"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "failed"
	}
}

func outcome(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		return "outcome_unknown"
	case errors.Is(err, ErrForbidden):
		return "denied"
	case errors.Is(err, idempotency.ErrMismatch):
		return "mismatch"
	case errors.Is(err, postgres.ErrCommitAborted):
		return "aborted"
	case errors.Is(err, ErrNotFound):
		return "not_found"
	case errors.Is(err, ErrDependencyUnavailable), errors.Is(err, postgres.ErrTarget):
		return "unavailable"
	case errors.Is(err, ErrDependencyTimeout), errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	return "failed"
}

func (inv Invitations) observe(ctx context.Context, phase string, elapsed time.Duration, result error, cause string) {
	postgres.Observe(ctx, inv.DB, "invitations postgres", phase, elapsed, outcome(result), cause)
}
