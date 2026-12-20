package inbox

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
)

func CheckPermissions(ctx context.Context, pool *pgxpool.Pool) error {
	var ready bool
	err := pool.QueryRow(ctx, `SELECT has_schema_privilege('app', 'USAGE')
        AND has_table_privilege('app.inbox', 'INSERT')
        AND has_table_privilege('app.inbox', 'SELECT')
        AND has_table_privilege('app.inbox_quarantine', 'INSERT')
        AND has_table_privilege('app.inbox_quarantine', 'SELECT')
        AND has_column_privilege('app.inbox_quarantine', 'last_seen_at', 'UPDATE')
        AND has_column_privilege('app.inbox_quarantine', 'attempt_count', 'UPDATE')`).Scan(&ready)
	if err != nil {
		return err
	}
	if !ready {
		return errors.New("inbox schema permissions unavailable")
	}
	return nil
}
