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

func commandResult(ctx context.Context, err error) (string, error) {
	kind, cause := postgres.Classify(ctx, err)
	switch kind {
	case postgres.Canceled:
		return cause, context.Canceled
	case postgres.Timeout:
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return cause, errors.Join(ErrDependencyTimeout, context.DeadlineExceeded)
		}
		return cause, ErrDependencyTimeout
	case postgres.Unavailable:
		return cause, ErrDependencyUnavailable
	case postgres.Target:
		return cause, postgres.ErrTarget
	default:
	}
	switch {
	case err == nil:
		return cause, nil
	case errors.Is(err, idempotency.ErrUnresolved):
		return "unresolved", idempotency.ErrUnresolved
	case errors.Is(err, idempotency.ErrMismatch):
		return "mismatch", idempotency.ErrMismatch
	case errors.Is(err, ErrReplayDenied):
		return "replay_denied", ErrReplayDenied
	case errors.Is(err, ErrForbidden):
		return "denied", ErrForbidden
	case errors.Is(err, ErrNotFound), errors.Is(err, pgx.ErrNoRows):
		return "not_found", ErrNotFound
	case errors.Is(err, ErrSourceTimeout):
		return "deadline", ErrSourceTimeout
	case errors.Is(err, ErrSourceUnavailable):
		return "source", ErrSourceUnavailable
	}
	return cause, errQuery
}

func (inv Invitations) classifyAndObserve(ctx context.Context, phase string, start time.Time, err error) error {
	cause, result := commandResult(ctx, err)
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
