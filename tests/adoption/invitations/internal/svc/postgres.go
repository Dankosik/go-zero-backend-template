package svc

import (
	"context"
	"errors"
	"time"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/adoption/invitations/internal/types"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	acquireTimeout = 50 * time.Millisecond
	readTimeout    = 450 * time.Millisecond
	writeTimeout   = 1350 * time.Millisecond
	commitReserve  = 550 * time.Millisecond
	WriteReserve   = commitReserve + local.CallerReserve
	writeSettings  = "SET LOCAL lock_timeout='650ms'; SET LOCAL statement_timeout='750ms'"
)

type Invitations struct {
	DB          *pgxpool.Pool
	CheckQuota  func(context.Context, string) error
	AfterCreate func(context.Context, pgx.Tx, string) error
}

func (inv Invitations) CheckStartup(ctx context.Context) error {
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
	if err = inv.classifyAndObserve(ctx, "schema", start, err); err != nil {
		return err
	}
	return inv.checkAccess(ctx)
}

func (inv Invitations) Ready(ctx context.Context) bool {
	return inv.checkAccess(ctx) == nil
}

func (inv Invitations) checkAccess(ctx context.Context) error {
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
	return inv.classifyAndObserve(ctx, "ready", start, err)
}

func (inv Invitations) acquire(ctx context.Context) (*pgxpool.Conn, error) {
	start := time.Now()
	conn, err := postgres.Acquire(ctx, inv.DB, acquireTimeout)
	if err == nil {
		return conn, nil
	}
	if ctx.Err() != nil {
		return nil, inv.classifyAndObserve(ctx, "acquire", start, err)
	}
	_, cause := classify(err)
	inv.observe(ctx, "acquire", time.Since(start), ErrDependencyUnavailable, cause)
	return nil, ErrDependencyUnavailable
}

func (inv Invitations) Create(parent context.Context, actor Actor, key, email string) (created types.Created, err error) {
	if !actor.valid() {
		return types.Created{}, ErrForbidden
	}
	op, cancel := local.OperationContext(parent, writeTimeout)
	defer cancel()
	deadline, _ := op.Deadline()
	work, stop := context.WithDeadline(op, deadline.Add(-commitReserve))
	defer stop()
	scope := idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.PrincipalID, Operation: string(CreateInvitation), Key: key}
	if saved, found, err := inv.lookup(work, actor, scope, email); err != nil || found {
		return saved, err
	}
	if inv.CheckQuota != nil {
		if failed := inv.CheckQuota(work, email); failed != nil {
			if saved, found, err := inv.lookup(work, actor, scope, email); err != nil || found {
				return saved, err
			}
			return types.Created{}, failed
		}
	}
	conn, err := inv.acquire(work)
	if err != nil {
		return types.Created{}, err
	}
	phase, start := "begin", time.Now()
	var cause string
	var tx pgx.Tx
	defer func() {
		finished := time.Now()
		var cleanup error
		if tx != nil {
			cleanup = postgres.Rollback(parent, tx)
		}
		rollbackTime := time.Since(finished)
		conn.Release()
		if cause != "" {
			inv.observe(parent, phase, finished.Sub(start), err, cause)
		}
		if cleanup != nil && !errors.Is(cleanup, pgx.ErrTxClosed) {
			_, reason := classify(cleanup)
			inv.observe(parent, "rollback", rollbackTime, cleanup, reason)
		}
	}()
	tx, err = conn.BeginTx(work, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		err, cause = commandResult(work, err)
		return types.Created{}, err
	}

	phase, start = "write", time.Now()
	var inserted bool
	created, inserted, err = inv.save(work, tx, actor, scope, email)
	if err != nil {
		err, cause = commandResult(work, err)
		return types.Created{}, err
	}
	if !inserted {
		return created, nil
	}
	if err = work.Err(); err != nil {
		phase = "before_commit"
		err, cause = commandResult(work, err)
		return types.Created{}, err
	}
	phase, start = "commit", time.Now()
	err = postgres.Commit(op, tx)
	_, cause = classify(err)
	if err != nil {
		return types.Created{}, err
	}
	return created, nil
}

func (inv Invitations) save(ctx context.Context, tx pgx.Tx, actor Actor, scope idempotency.Scope, email string) (types.Created, bool, error) {
	if _, err := tx.Exec(ctx, writeSettings); err != nil {
		return types.Created{}, false, err
	}
	if err := RecheckCreateTx(ctx, tx, actor); err != nil {
		return types.Created{}, false, err
	}
	created := types.Created{ID: uuid.NewString()}
	candidate, err := receipt(created, email)
	if err != nil {
		return types.Created{}, false, err
	}
	saved, inserted, err := idempotency.SaveTx(ctx, tx, scope, candidate, deferUntilAuthorized)
	if err != nil {
		return types.Created{}, false, err
	}
	if !inserted {
		winner, err := replay(ctx, tx, actor, saved, email)
		return winner, false, err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.invitations (id, team_id, created_by, email)
		VALUES ($1, $2, $3, $4)`, created.ID, actor.TenantID, actor.PrincipalID, email)
	if err != nil {
		return types.Created{}, false, err
	}
	if tag.RowsAffected() != 1 {
		return types.Created{}, false, postgres.ErrTarget
	}
	if inv.AfterCreate != nil {
		if err := inv.AfterCreate(ctx, tx, created.ID); err != nil {
			return types.Created{}, false, err
		}
	}
	return created, true, nil
}

func (inv Invitations) Get(parent context.Context, actor Actor, id string) (types.Invitation, error) {
	if !actor.valid() {
		return types.Invitation{}, ErrForbidden
	}
	ctx, cancel := local.OperationContext(parent, readTimeout)
	defer cancel()
	conn, err := inv.acquire(ctx)
	if err != nil {
		return types.Invitation{}, err
	}
	start := time.Now()
	invitation, err := Get(ctx, conn, actor, id)
	conn.Release()
	if err = inv.classifyAndObserve(ctx, "read", start, err); err != nil {
		return types.Invitation{}, err
	}
	return invitation, nil
}
