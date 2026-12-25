package svc

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

var errQuery = errors.New("invitation query failed")

func mapError(ctx context.Context, err error) postgres.Result {
	kind, outcome, cause := postgres.TechnicalOutcome(ctx, err)
	switch kind {
	case postgres.Canceled:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: context.Canceled}
	case postgres.Timeout:
		mapped := ErrDependencyTimeout
		if errors.Is(err, ErrSourceTimeout) || errors.Is(err, ErrSourceUnavailable) {
			mapped = ErrSourceTimeout
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			mapped = errors.Join(mapped, context.DeadlineExceeded)
		}
		return postgres.Result{Outcome: outcome, Cause: cause, Err: mapped}
	case postgres.Unavailable:
		mapped := ErrDependencyUnavailable
		if errors.Is(err, ErrSourceUnavailable) {
			mapped = ErrSourceUnavailable
		}
		return postgres.Result{Outcome: outcome, Cause: cause, Err: mapped}
	case postgres.Target:
		return postgres.Result{Outcome: outcome, Cause: cause, Err: postgres.ErrTarget}
	default:
	}
	switch {
	case errors.Is(err, idempotency.ErrUnresolved):
		return postgres.Result{Outcome: "outcome_unknown", Cause: "unresolved", Err: idempotency.ErrUnresolved}
	case errors.Is(err, idempotency.ErrMismatch):
		return postgres.Result{Outcome: "mismatch", Cause: "mismatch", Err: idempotency.ErrMismatch}
	case errors.Is(err, ErrReplayDenied):
		return postgres.Result{Outcome: "denied", Cause: "replay_denied", Err: ErrReplayDenied}
	case errors.Is(err, ErrForbidden):
		return postgres.Result{Outcome: "denied", Cause: "denied", Err: ErrForbidden}
	case errors.Is(err, ErrNotFound), errors.Is(err, pgx.ErrNoRows):
		return postgres.Result{Outcome: "not_found", Cause: "not_found", Err: ErrNotFound}
	case errors.Is(err, ErrSourceTimeout):
		return postgres.Result{Outcome: "timeout", Cause: "deadline", Err: ErrSourceTimeout}
	case errors.Is(err, ErrSourceUnavailable):
		return postgres.Result{Outcome: "unavailable", Cause: "source", Err: ErrSourceUnavailable}
	default:
		return postgres.Result{Outcome: "failed", Cause: cause, Err: errQuery}
	}
}

func OperationOutcome(err error) local.OperationOutcome {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		return local.OutcomeUnknown
	case errors.Is(err, idempotency.ErrMismatch):
		return local.OutcomeMismatch
	case errors.Is(err, ErrInProgress):
		return local.OutcomeInProgress
	case errors.Is(err, ErrReplayDenied), errors.Is(err, ErrForbidden):
		return local.OutcomeDenied
	case errors.Is(err, postgres.ErrCommitAborted):
		return local.OutcomeAborted
	case errors.Is(err, ErrDependencyTimeout), errors.Is(err, context.DeadlineExceeded):
		return local.OutcomeTimeout
	case errors.Is(err, ErrDependencyUnavailable):
		return local.OutcomeUnavailable
	case errors.Is(err, context.Canceled):
		return local.OutcomeCanceled
	default:
		return local.OutcomeFailed
	}
}
