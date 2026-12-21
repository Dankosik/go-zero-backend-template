package svc

import (
	"context"
	"errors"

	"example.com/backend/internal/platform/identity/browser"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type ServiceContext struct {
	Pool     *pgxpool.Pool
	MaxBytes int64
}

const readyQuery = `SELECT has_table_privilege('employees', 'SELECT')
	AND has_table_privilege('confirmations', 'INSERT')
	AND has_column_privilege('confirmations', 'account_id', 'INSERT')
	AND has_column_privilege('confirmations', 'value', 'INSERT')
	AND NOT EXISTS (SELECT account_id, issuer, subject FROM employees WHERE false)`

func Ready(ctx context.Context, pool *pgxpool.Pool) bool {
	if !browser.Ready(ctx, pool) {
		return false
	}
	var ok bool
	err := pool.QueryRow(ctx, readyQuery).Scan(&ok)
	return err == nil && ok
}

func Employees(pool *pgxpool.Pool) browser.Accounts {
	return func(ctx context.Context, issuer, subject string, _ bool) (uuid.UUID, error) {
		var id uuid.UUID
		err := pool.QueryRow(ctx, "SELECT account_id FROM employees WHERE issuer = $1 AND subject = $2", issuer, subject).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, browser.ErrForbidden
		}
		return id, err
	}
}
