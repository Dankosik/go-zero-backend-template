// Package command coordinates scoped request receipts and transactional work.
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

// Candidate pairs a new response with its durable receipt and required writes.
// Apply runs only for the winner, synchronously inside the preparing transaction.
type Candidate[T any] struct {
	Value   T
	Receipt idempotency.Receipt
	Apply   func(context.Context, pgx.Tx, T) error
}

// Run looks up a receipt before starting a transaction. On a miss, prepare
// may read and lock rows to recheck mutable preconditions. On success it must
// supply a non-nil Apply for the winner's business writes. Run passes the
// preparing context, transaction, and candidate value to Apply. Both
// fast and racing replays must authorize the saved object before comparing
// intent. denied identifies the service's permission error for metrics.
// Any error returns a zero value and empty outcome, including commit uncertainty.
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
		if metric != "" {
			idempotency.RecordOutcome(ctx, scope.Operation, metric)
		}
		var zero T
		return zero, "", err
	}
	idempotency.RecordOutcome(ctx, scope.Operation, got.outcome)
	return got.value, got.outcome, nil
}

// IsOutcomeUnknown reports whether err leaves the write outcome unresolved.
func IsOutcomeUnknown(err error) bool {
	return errors.Is(err, postgres.ErrCommitUnknown) || errors.Is(err, idempotency.ErrUnresolved)
}

// ErrorOutcome classifies receipt and commit failures for service diagnostics.
// Other failures have no receipt outcome.
func ErrorOutcome(err, denied error) idempotency.Outcome {
	switch {
	case IsOutcomeUnknown(err):
		return idempotency.OutcomeUnknown
	case errors.Is(err, idempotency.ErrMismatch):
		return idempotency.OutcomeMismatch
	case errors.Is(err, denied):
		return idempotency.OutcomeDenied
	case errors.Is(err, postgres.ErrCommitAborted):
		return idempotency.OutcomeAborted
	default:
		return ""
	}
}
