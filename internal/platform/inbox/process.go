package inbox

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx"
)

var (
	ErrUncertain   = errors.New("inbox commit uncertain")
	ErrQuarantined = errors.New("inbox quarantine committed")
)

func Process(ctx context.Context, pool *pgxpool.Pool, d Delivery, apply func(context.Context, pgx.Tx, Delivery) error) error {
	err := Transact(ctx, pool, func(tx pgx.Tx) error { return apply(ctx, tx, d) })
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
	default:
		return err
	}
	if err := Transact(ctx, pool, func(tx pgx.Tx) error { return CaptureTx(ctx, tx, d, reason) }); err != nil {
		return err
	}
	logx.WithContext(ctx).Infow("inbox_quarantined", logx.Field("reason", reason))
	return ErrQuarantined
}

func Transact(ctx context.Context, pool *pgxpool.Pool, work func(pgx.Tx) error) error {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	commitReturned := false
	defer func() {
		if commitReturned {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 100*time.Millisecond)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	if err := work(tx); err != nil {
		return err
	}
	err = tx.Commit(ctx)
	commitReturned = true
	if err != nil {
		if errors.Is(err, pgx.ErrTxCommitRollback) {
			return err
		}
		return ErrUncertain
	}
	return nil
}
