package svc

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
)

const (
	acquireTimeout       = 50 * time.Millisecond
	slowAcquireThreshold = 10 * time.Millisecond
	readTimeout          = 450 * time.Millisecond
	writeTimeout         = 1350 * time.Millisecond
	commitReserve        = 550 * time.Millisecond
	WriteReserve         = commitReserve + correlation.CallerReserve
)

type Invitations struct {
	DB                *pgxpool.Pool
	AfterCreate       func(context.Context, pgx.Tx, string) error
	DeliveryAccessSQL string
}

func (inv Invitations) db() postgres.Operation {
	return postgres.Operation{
		Pool:                 inv.DB,
		Message:              "invitations postgres",
		MapError:             mapError,
		AcquireTimeout:       acquireTimeout,
		SlowAcquireThreshold: slowAcquireThreshold,
		CommitReserve:        commitReserve,
	}
}

func (inv Invitations) CheckStartup(ctx context.Context) error {
	if err := inv.CheckSchema(ctx); err != nil {
		return err
	}
	return inv.checkAccess(ctx)
}

func (inv Invitations) CheckSchema(ctx context.Context) error {
	start := time.Now()
	var compatible bool
	err := inv.DB.QueryRow(ctx, `SELECT count(*) = 22 FROM pg_catalog.pg_attribute
		WHERE attnotnull AND NOT attisdropped AND CASE attrelid
		WHEN 'app.invitations'::regclass THEN
			(attname IN ('id', 'team_id', 'created_by') AND atttypid = 'uuid'::regtype)
			OR (attname = 'email' AND atttypid = 'text'::regtype)
			OR (attname = 'access_revoked' AND atttypid = 'boolean'::regtype)
		WHEN 'app.request_receipt'::regclass THEN
			(attname IN ('tenant_id', 'principal_id', 'idempotency_key') AND atttypid = 'uuid'::regtype)
			OR (attname = 'operation' AND atttypid = 'text'::regtype)
			OR (attname IN ('http_status', 'response_version', 'comparison_version') AND atttypid = 'bigint'::regtype)
			OR (attname IN ('intent', 'response') AND atttypid = 'jsonb'::regtype)
		WHEN 'app.invitation_accounts'::regclass THEN
			(attname IN ('issuer', 'subject') AND atttypid = 'text'::regtype)
			OR (attname = 'account_id' AND atttypid = 'uuid'::regtype)
		WHEN 'app.team_members'::regclass THEN
			(attname IN ('team_id', 'account_id') AND atttypid = 'uuid'::regtype)
			OR (attname IN ('active', 'can_invite', 'can_read_invitations') AND atttypid = 'boolean'::regtype)
		END`).Scan(&compatible)
	if err == nil && !compatible {
		err = postgres.ErrTarget
	}
	return inv.observeCheck(ctx, "schema", start, err)
}

func (inv Invitations) Ready(ctx context.Context) bool {
	return inv.checkAccess(ctx) == nil
}

func (inv Invitations) checkAccess(ctx context.Context) error {
	if err := inv.CheckStoreAccess(ctx); err != nil {
		return err
	}
	if inv.DeliveryAccessSQL != "" {
		return inv.CheckDeliveryAccess(ctx)
	}
	return nil
}

func (inv Invitations) CheckStoreAccess(ctx context.Context) error {
	start := time.Now()
	var ready bool
	err := inv.DB.QueryRow(ctx, `SELECT NOT pg_is_in_recovery()
		AND NOT current_setting('transaction_read_only')::boolean
		AND has_column_privilege('app.invitations', 'id', 'INSERT')
		AND has_column_privilege('app.invitations', 'team_id', 'INSERT')
		AND has_column_privilege('app.invitations', 'created_by', 'INSERT')
		AND has_column_privilege('app.invitations', 'email', 'INSERT')
		AND has_table_privilege('app.request_receipt', 'INSERT')`).Scan(&ready)
	if err == nil && !ready {
		err = postgres.ErrTarget
	}
	if err == nil {
		err = CheckMembership(ctx, inv.DB)
	}
	if err == nil {
		err = CheckInvitations(ctx, inv.DB)
	}
	if err == nil {
		err = idempotency.CheckReplay(ctx, inv.DB)
	}
	return inv.observeCheck(ctx, "ready", start, err)
}

func (inv Invitations) CheckDeliveryAccess(ctx context.Context) error {
	start := time.Now()
	var ready bool
	err := inv.DB.QueryRow(ctx, inv.DeliveryAccessSQL).Scan(&ready)
	if err == nil && !ready {
		err = postgres.ErrTarget
	}
	return inv.observeCheck(ctx, "delivery", start, err)
}

func (inv Invitations) observeCheck(ctx context.Context, phase string, start time.Time, err error) error {
	observer := inv.db().Observer
	observer.MapError = nil
	return observer.Observe(ctx, phase, start, err)
}
