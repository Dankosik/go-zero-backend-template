package command

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
)

type Op[T any] struct {
	Scope              idempotency.Scope
	Timeout            time.Duration
	Message            string
	Denied             error
	TimedOut           error
	Unavailable        error
	CheckBeforeLookup  func() error
	PrepareCandidateTx func(context.Context, pgx.Tx) (T, idempotency.Receipt, error)
	ApplyWinnerTx      func(context.Context, pgx.Tx, T) error
	Replay             func(context.Context, idempotency.RowQuerier, idempotency.Receipt) (T, error)
}

func Run[T any](parent context.Context, db postgres.Operation, op Op[T]) (T, idempotency.Outcome, error) {
	ctx, cancel := correlation.OperationContext(correlation.WithOperationRef(parent, op.Scope.Ref()), op.Timeout)
	defer cancel()
	value, outcome, err := op.execute(ctx, db)
	idempotency.RecordOutcome(ctx, op.Scope.Operation, outcome)
	slog.LogAttrs(ctx, slog.LevelInfo, op.Message, slog.String("op_outcome", op.logOutcome(outcome, err)))
	if err != nil {
		var zero T
		return zero, "", err
	}
	return value, outcome, nil
}

func (op Op[T]) execute(ctx context.Context, db postgres.Operation) (T, idempotency.Outcome, error) {
	if err := op.CheckBeforeLookup(); err != nil {
		var zero T
		return zero, ErrorOutcome(err, op.Denied), err
	}
	type result struct {
		value   T
		outcome idempotency.Outcome
	}
	lookup := func(ctx context.Context, conn *pgx.Conn) (result, bool, error) {
		saved, err := idempotency.Lookup(ctx, conn, op.Scope)
		if errors.Is(err, pgx.ErrNoRows) {
			return result{}, false, nil
		}
		if err != nil {
			return result{}, false, err
		}
		value, err := op.Replay(ctx, conn, saved)
		return result{value: value, outcome: idempotency.OutcomeReplayed}, true, err
	}
	var applyAttempted bool
	got, err := db.Write(ctx, lookup, func(ctx context.Context, tx pgx.Tx) (result, bool, error) {
		value, candidateReceipt, err := op.PrepareCandidateTx(ctx, tx)
		if err != nil {
			return result{}, false, err
		}
		saved, inserted, err := idempotency.SaveTx(ctx, tx, op.Scope, candidateReceipt)
		if err != nil {
			return result{}, false, err
		}
		if !inserted {
			start := time.Now()
			winner, err := op.Replay(ctx, tx, saved)
			if err != nil {
				return result{}, false, err
			}
			_ = db.Observe(ctx, "replay", start, nil)
			return result{value: winner, outcome: idempotency.OutcomeReplayedRace}, false, nil
		}
		applyAttempted = true
		if err := op.ApplyWinnerTx(ctx, tx, value); err != nil {
			return result{}, false, err
		}
		return result{value: value, outcome: idempotency.OutcomeCreated}, true, nil
	})
	if err != nil {
		got.outcome = ErrorOutcome(err, op.Denied)
		if got.outcome == "" && applyAttempted {
			got.outcome = idempotency.OutcomeAborted
		}
	}
	return got.value, got.outcome, err
}

func (op Op[T]) logOutcome(outcome idempotency.Outcome, err error) string {
	switch {
	case outcome != "":
		return string(outcome)
	case errors.Is(err, op.TimedOut), errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, op.Unavailable):
		return "unavailable"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "failed"
	}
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
	case errors.Is(err, idempotency.ErrInProgress):
		return idempotency.OutcomeInProgress
	case denied != nil && errors.Is(err, denied):
		return idempotency.OutcomeDenied
	case errors.Is(err, postgres.ErrCommitAborted):
		return idempotency.OutcomeAborted
	default:
		return ""
	}
}
