package migrate

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

func checkValidIndexes(ctx context.Context, db *sql.DB) error {
	var valid bool
	err := db.QueryRowContext(ctx, `SELECT NOT EXISTS (
		SELECT 1 FROM pg_catalog.pg_index i
		JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'app' AND NOT i.indisvalid
	)`).Scan(&valid)
	if err != nil {
		return failure(ctx, fmt.Errorf("query app index validity: %w", ErrPostconditions))
	}
	if !valid {
		return failure(ctx, fmt.Errorf("invalid index in app schema: %w", ErrPostconditions))
	}
	return nil
}

func verifyPostconditions(ctx context.Context, db *sql.DB, queries []string) (err error) {
	if err := checkValidIndexes(ctx, db); err != nil {
		return err
	}
	if len(queries) == 0 {
		return ctx.Err()
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return failure(ctx, errSession)
	}
	defer func() {
		if e := tx.Rollback(); e != nil && !errors.Is(e, sql.ErrTxDone) {
			err = errors.Join(err, errSession)
		}
	}()
	for i, query := range queries {
		if !passesCheck(ctx, tx, query) {
			return failure(ctx, fmt.Errorf("postcondition check %d failed: %w", i+1, ErrPostconditions))
		}
	}
	return ctx.Err()
}

func passesCheck(ctx context.Context, tx *sql.Tx, query string) bool {
	rows, err := tx.QueryContext(ctx, query)
	if err != nil {
		return false
	}
	defer func() { _ = rows.Close() }()
	count, ok := 0, true
	for rows.Next() {
		var value any
		if rows.Scan(&value) != nil || value != true {
			ok = false
		}
		count++
	}
	extra := rows.NextResultSet()
	return rows.Close() == nil && rows.Err() == nil && !extra && ok && count == 1
}
