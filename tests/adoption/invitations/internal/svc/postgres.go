package svc

import (
	"context"
	"errors"
	"time"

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
	DB *pgxpool.Pool
}

func (inv Invitations) CheckStartup(ctx context.Context) error {
	start := time.Now()
	var compatible bool
	err := inv.DB.QueryRow(ctx, `SELECT count(*) = 5 FROM pg_catalog.pg_attribute
		WHERE attrelid = 'app.invitation'::regclass
		  AND attnotnull AND NOT attisdropped
		  AND ((attname IN ('id', 'request_key') AND atttypid = 'uuid'::regtype)
		    OR (attname IN ('tenant_id', 'principal_id', 'email') AND atttypid = 'text'::regtype))`).Scan(&compatible)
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
		AND NOT EXISTS (SELECT id, email, tenant_id, principal_id FROM app.invitation WHERE false)
		AND has_column_privilege('app.invitation', 'id', 'INSERT')
		AND has_column_privilege('app.invitation', 'tenant_id', 'INSERT')
		AND has_column_privilege('app.invitation', 'principal_id', 'INSERT')
		AND has_column_privilege('app.invitation', 'request_key', 'INSERT')
		AND has_column_privilege('app.invitation', 'email', 'INSERT')`).Scan(&ready)
	if err == nil && !ready {
		err = postgres.ErrTarget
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
	if actor.TenantID == "" || actor.PrincipalID == "" {
		return types.Created{}, ErrForbidden
	}
	op, cancel := local.OperationContext(parent, writeTimeout)
	defer cancel()
	deadline, _ := op.Deadline()
	work, stop := context.WithDeadline(op, deadline.Add(-commitReserve))
	defer stop()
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

	id := uuid.NewString()
	phase, start = "write", time.Now()
	if err = insert(work, tx, id, actor, key, email); err != nil {
		err, cause = commandResult(work, err)
		return types.Created{}, err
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
	return types.Created{ID: id}, nil
}

func insert(work context.Context, tx pgx.Tx, id string, actor Actor, key, email string) error {
	if _, err := tx.Exec(work, writeSettings); err != nil {
		return err
	}
	tag, err := tx.Exec(work, `INSERT INTO app.invitation (id, tenant_id, principal_id, request_key, email)
		VALUES ($1, $2, $3, $4, $5)`, id, actor.TenantID, actor.PrincipalID, key, email)
	if err == nil && tag.RowsAffected() != 1 {
		return postgres.ErrTarget
	}
	return err
}

func (inv Invitations) Get(parent context.Context, actor Actor, id string) (types.Invitation, error) {
	if actor.TenantID == "" || actor.PrincipalID == "" {
		return types.Invitation{}, ErrForbidden
	}
	ctx, cancel := local.OperationContext(parent, readTimeout)
	defer cancel()
	conn, err := inv.acquire(ctx)
	if err != nil {
		return types.Invitation{}, err
	}
	start := time.Now()
	invitation, err := readInvitation(ctx, conn, actor, id)
	if err = inv.classifyAndObserve(ctx, "read", start, err); err != nil {
		return types.Invitation{}, err
	}
	return invitation, nil
}

func readInvitation(ctx context.Context, conn *pgxpool.Conn, actor Actor, id string) (types.Invitation, error) {
	defer conn.Release()
	var invitation types.Invitation
	err := conn.QueryRow(ctx, `SELECT id, email FROM app.invitation
		WHERE tenant_id=$1 AND principal_id=$2 AND id=$3`, actor.TenantID, actor.PrincipalID, id).Scan(&invitation.ID, &invitation.Email)
	return invitation, err
}
