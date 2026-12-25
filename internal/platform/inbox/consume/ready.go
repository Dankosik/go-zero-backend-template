package inbox

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const accessSQL = `SELECT has_schema_privilege('app', 'USAGE')
        AND has_table_privilege('app.inbox', 'INSERT')
        AND has_table_privilege('app.inbox', 'SELECT')
        AND has_table_privilege('app.inbox_quarantine', 'INSERT')
        AND has_table_privilege('app.inbox_quarantine', 'SELECT')
        AND has_column_privilege('app.inbox_quarantine', 'last_seen_at', 'UPDATE')
        AND has_column_privilege('app.inbox_quarantine', 'attempt_count', 'UPDATE')`

var (
	ErrConfig = errors.New("inbox_config_invalid")
	ErrAccess = errors.New("inbox_access_failed")
)

type Subscriber struct {
	pool *pgxpool.Pool
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool, query string) error {
	if strings.TrimSpace(query) == "" {
		return ErrConfig
	}
	if pool == nil {
		return ErrAccess
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var ready bool
	err := pool.QueryRow(ctx, query).Scan(&ready)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg.Code == pgerrcode.InsufficientPrivilege {
			return ErrAccess
		}
		return err
	}
	if !ready {
		return ErrAccess
	}
	return nil
}

// CheckInboxAccess verifies that pool holds the required privileges on app.inbox
// and app.inbox_quarantine.
func CheckInboxAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return CheckAccess(ctx, pool, accessSQL)
}

// NewSubscriber verifies inbox privileges on pool and returns a ready Subscriber.
func NewSubscriber(ctx context.Context, pool *pgxpool.Pool) (*Subscriber, error) {
	if err := CheckInboxAccess(ctx, pool); err != nil {
		return nil, err
	}
	return &Subscriber{pool: pool}, nil
}

// NewSubscriberFromPool returns a Subscriber backed by pool without re-running
// CheckInboxAccess. Callers must verify privileges with CheckInboxAccess during startup.
func NewSubscriberFromPool(pool *pgxpool.Pool) *Subscriber {
	return &Subscriber{pool: pool}
}
