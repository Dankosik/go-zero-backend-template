package command

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
)

type Candidate[T any] struct {
	Value   T
	Receipt idempotency.Receipt
	Apply   func(context.Context, pgx.Tx, T) error
}

func Run[T any](ctx context.Context, db postgres.Operation, scope idempotency.Scope, denied error,
	prepare func(context.Context, pgx.Tx) (Candidate[T], error),
	replay func(context.Context, idempotency.RowQuerier, idempotency.Receipt) (T, error),
) (T, idempotency.Outcome, error) {
	if correlation.OperationRef(ctx) == "" {
		ctx = correlation.WithOperationRef(ctx, scope.Ref())
	}
	type result struct {
		value   T
		outcome idempotency.Outcome
	}
	lookup := func(ctx context.Context, conn *pgx.Conn) (result, bool, error) {
		saved, err := idempotency.Lookup(ctx, conn, scope)
		if errors.Is(err, pgx.ErrNoRows) {
			return result{}, false, nil
		}
		if err != nil {
			return result{}, false, err
		}
		value, err := replay(ctx, conn, saved)
		return result{value: value, outcome: idempotency.OutcomeReplayed}, true, err
	}
	var applyAttempted bool
	got, err := db.Write(ctx, lookup, func(ctx context.Context, tx pgx.Tx) (result, bool, error) {
		candidate, err := prepare(ctx, tx)
		if err != nil {
			return result{}, false, err
		}
		saved, inserted, err := idempotency.SaveTx(ctx, tx, scope, candidate.Receipt)
		if err != nil {
			return result{}, false, err
		}
		if !inserted {
			start := time.Now()
			winner, err := replay(ctx, tx, saved)
			if err != nil {
				return result{}, false, err
			}
			_ = db.Observe(ctx, "replay", start, nil)
			return result{value: winner, outcome: idempotency.OutcomeReplayedRace}, false, nil
		}
		applyAttempted = true
		if err := candidate.Apply(ctx, tx, candidate.Value); err != nil {
			return result{}, false, err
		}
		return result{value: candidate.Value, outcome: idempotency.OutcomeCreated}, true, nil
	})
	if err != nil {
		metric := ErrorOutcome(err, denied)
		if metric == "" && applyAttempted {
			metric = idempotency.OutcomeAborted
		}
		idempotency.RecordOutcome(ctx, scope.Operation, metric)
		var zero T
		return zero, "", err
	}
	idempotency.RecordOutcome(ctx, scope.Operation, got.outcome)
	return got.value, got.outcome, nil
}

func IsOutcomeUnknown(err error) bool {
	return errors.Is(err, postgres.ErrCommitUnknown) || errors.Is(err, idempotency.ErrUnresolved)
}

func ErrorOutcome(err, denied error) idempotency.Outcome {
	switch {
	case IsOutcomeUnknown(err):
		return idempotency.OutcomeUnknown
	case errors.Is(err, idempotency.ErrMismatch):
		return idempotency.OutcomeMismatch
	case denied != nil && errors.Is(err, denied):
		return idempotency.OutcomeDenied
	case errors.Is(err, postgres.ErrCommitAborted):
		return idempotency.OutcomeAborted
	default:
		return ""
	}
}
