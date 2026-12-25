package svc

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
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

func RecordSourceError(ctx context.Context, err error) {
	switch {
	case errors.Is(err, ErrSourceTimeout):
		identity.RecordAuthSourceError(ctx, identity.AuthSourceTimeout)
	case errors.Is(err, ErrSourceUnavailable):
		identity.RecordAuthSourceError(ctx, identity.AuthSourceUnavailable)
	}
}

func idempotencyOutcome(err error) (idempotency.Outcome, bool) {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		return idempotency.OutcomeUnknown, true
	case errors.Is(err, idempotency.ErrMismatch):
		return idempotency.OutcomeMismatch, true
	case errors.Is(err, ErrInProgress):
		return idempotency.OutcomeInProgress, true
	case errors.Is(err, ErrForbidden):
		return idempotency.OutcomeDenied, true
	case errors.Is(err, postgres.ErrCommitAborted):
		return idempotency.OutcomeAborted, true
	default:
		return "", false
	}
}

func OperationOutcome(err error) string {
	if outcome, ok := idempotencyOutcome(err); ok {
		return string(outcome)
	}
	switch {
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
