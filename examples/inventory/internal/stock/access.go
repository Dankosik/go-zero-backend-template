package stock

import (
	"context"
	"time"

	"example.com/backend/internal/platform/postgres"
)

const accessProjectionSQL = `SELECT i.tenant_id, i.sku, i.available,
	r.tenant_id, r.reservation_id, r.order_id, r.principal_id, r.request_key, r.sku, r.quantity, r.created_at,
	d.tenant_id, d.reservation_id, d.principal_id, d.request_key, d.outcome, d.reason, d.evidence_ref, d.decided_at
	FROM app.stock_item i
	CROSS JOIN app.stock_reservation r
	CROSS JOIN app.stock_reservation_decision d
	LIMIT 0`

func (s Store) CheckStartup(ctx context.Context) error {
	if s.DB == nil {
		return postgres.ErrTarget
	}
	start := time.Now()
	var compatible bool
	err := s.DB.QueryRow(ctx, `SELECT count(*) = 19 FROM pg_catalog.pg_attribute
		WHERE attnotnull AND NOT attisdropped AND CASE attrelid
		WHEN 'app.stock_item'::regclass THEN
			(attname = 'tenant_id' AND atttypid = 'uuid'::regtype)
			OR (attname = 'sku' AND atttypid = 'text'::regtype)
			OR (attname = 'available' AND atttypid = 'bigint'::regtype)
		WHEN 'app.stock_reservation'::regclass THEN
			(attname IN ('tenant_id', 'reservation_id', 'order_id', 'principal_id', 'request_key') AND atttypid = 'uuid'::regtype)
			OR (attname = 'sku' AND atttypid = 'text'::regtype)
			OR (attname = 'quantity' AND atttypid = 'bigint'::regtype)
			OR (attname = 'created_at' AND atttypid = 'timestamptz'::regtype)
		WHEN 'app.stock_reservation_decision'::regclass THEN
			(attname IN ('tenant_id', 'reservation_id', 'principal_id', 'request_key') AND atttypid = 'uuid'::regtype)
			OR (attname IN ('outcome', 'reason', 'evidence_ref') AND atttypid = 'text'::regtype)
			OR (attname = 'decided_at' AND atttypid = 'timestamptz'::regtype)
		END`).Scan(&compatible)
	if err == nil && !compatible {
		err = postgres.ErrTarget
	}
	if err := s.classifyAndObserve(ctx, "schema", start, err); err != nil {
		return err
	}
	return s.checkAccess(ctx)
}

func (s Store) Ready(ctx context.Context) bool {
	return s.DB != nil && s.checkAccess(ctx) == nil
}

func (s Store) checkAccess(ctx context.Context) error {
	start := time.Now()
	var ready bool
	err := s.DB.QueryRow(ctx, `SELECT NOT pg_is_in_recovery()
		AND NOT current_setting('transaction_read_only')::boolean
		AND has_column_privilege('app.stock_item', 'available', 'UPDATE')
		AND has_column_privilege('app.stock_reservation', 'tenant_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation', 'reservation_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation', 'order_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation', 'principal_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation', 'request_key', 'INSERT')
		AND has_column_privilege('app.stock_reservation', 'sku', 'INSERT')
		AND has_column_privilege('app.stock_reservation', 'quantity', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'tenant_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'reservation_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'principal_id', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'request_key', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'outcome', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'reason', 'INSERT')
		AND has_column_privilege('app.stock_reservation_decision', 'evidence_ref', 'INSERT')`).Scan(&ready)
	if err == nil && !ready {
		err = postgres.ErrTarget
	}
	if err == nil {
		_, err = s.DB.Exec(ctx, accessProjectionSQL)
	}
	return s.classifyAndObserve(ctx, "ready", start, err)
}
