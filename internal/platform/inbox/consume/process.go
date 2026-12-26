package inbox

import (
	"context"
	"errors"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
)

var (
	ErrUncertain   = errors.New("inbox commit uncertain")
	ErrQuarantined = errors.New("inbox quarantine committed")
)

func Process(ctx context.Context, pool *pgxpool.Pool, d Delivery, apply func(context.Context, pgx.Tx, Delivery) error) error {
	return process(ctx, ctx, pool, d, apply)
}

func process(ctx, work context.Context, pool *pgxpool.Pool, d Delivery, apply Apply) error {
	if apply == nil {
		return ErrConfig
	}
	if pool == nil {
		return ErrAccess
	}
	err := Transact(work, pool, func(tx pgx.Tx) error { return apply(work, tx, d) })
	var reason Reason
	switch {
	case err == nil, errors.Is(err, ErrUncertain):
		return err
	case errors.Is(err, ErrInvalid):
		reason = Invalid
	case errors.Is(err, ErrIncompatible):
		reason = Incompatible
	case errors.Is(err, ErrConflict):
		reason = Conflict
	case d.Final:
		reason = Exhausted
	case errors.Is(err, ErrQuarantined):
		return errors.New("handler cannot confirm quarantine")
	default:
		return err
	}
	if err := Transact(ctx, pool, func(tx pgx.Tx) error { return CaptureTx(ctx, tx, d, reason) }); err != nil {
		return err
	}
	deliveryLogger(d).InfoContext(ctx, "inbox_quarantined", slog.String("reason", string(reason)))
	return ErrQuarantined
}

func Transact(ctx context.Context, pool *pgxpool.Pool, work func(pgx.Tx) error) error {
	if work == nil {
		return ErrConfig
	}
	if pool == nil {
		return ErrAccess
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	if err := work(tx); err != nil {
		return err
	}
	err = postgres.Commit(ctx, tx)
	if errors.Is(err, postgres.ErrCommitUnknown) {
		return errors.Join(ErrUncertain, err)
	}
	return err
}
