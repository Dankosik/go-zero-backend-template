package payworker

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/internal/paymentstate"
	"example.com/backend/internal/platform/jobs"
)

func CheckEventsMode(ctx context.Context, pool *pgxpool.Pool) error {
	return checkMode(ctx, pool, paymentstate.SettlementEvents)
}

func checkMode(ctx context.Context, pool *pgxpool.Pool, mode string) error {
	return jobs.CheckAccess(ctx, pool, `SELECT count(*) = 1 AND count(*) FILTER (WHERE mode = $1) = 1
		AND NOT has_any_column_privilege('app.settlement_mode', 'INSERT,UPDATE')
		AND NOT has_table_privilege('app.settlement_mode', 'DELETE,TRUNCATE')
		FROM app.settlement_mode`, mode)
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccess(ctx, pool, `SELECT has_table_privilege('app.payments', 'SELECT')
		AND (SELECT bool_and(has_column_privilege('app.payments', col, 'UPDATE'))
			FROM unnest(ARRAY['payment_token','status','dispatch_count','inquiry_count',
				'uncertain_since','provider_name','provider_charge_id','decline_code',
				'evidence_source','outcome_event_id','last_error_code','river_job_id','finalized_at']) AS col)`)
}

func CheckFactAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return jobs.CheckAccess(ctx, pool, `SELECT has_table_privilege('app.payment_facts', 'SELECT')
		AND has_table_privilege('app.payment_facts', 'INSERT')`)
}
