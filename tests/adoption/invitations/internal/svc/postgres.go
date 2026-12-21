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

const CommitReserve = 550 * time.Millisecond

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
	if err = inv.command(ctx, "schema", start, err); err != nil {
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
	return inv.command(ctx, "ready", start, err)
}

func operationContext(parent context.Context, maximum time.Duration) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(maximum)
	if limit, ok := parent.Deadline(); ok && limit.Add(-local.CallerReserve).Before(deadline) {
		deadline = limit.Add(-local.CallerReserve)
	}
	return context.WithDeadline(parent, deadline)
}

func (inv Invitations) acquire(ctx context.Context) (*pgxpool.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	start := time.Now()
	wait, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	conn, err := inv.DB.Acquire(wait)
	if err == nil && wait.Err() != nil {
		conn.Release()
		err = wait.Err()
	}
	var result error
	if err != nil {
		result = ctx.Err()
		if result == nil {
			result = ErrDependencyUnavailable
		}
	}
	_, cause := classify(err)
	inv.observe(ctx, "acquire", start, result, cause)
	return conn, result
}

func (inv Invitations) Create(parent context.Context, actor Actor, key, email string) (types.Created, error) {
	if actor.TenantID == "" || actor.PrincipalID == "" {
		return types.Created{}, ErrForbidden
	}
	op, cancel := operationContext(parent, 1350*time.Millisecond)
	defer cancel()
	deadline, _ := op.Deadline()
	work, stop := context.WithDeadline(op, deadline.Add(-CommitReserve))
	defer stop()
	conn, err := inv.acquire(work)
	if err != nil {
		return types.Created{}, err
	}
	defer conn.Release()

	start := time.Now()
	tx, err := conn.BeginTx(work, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err == nil {
		defer inv.rollback(parent, tx)
	}
	if err = inv.command(work, "begin", start, err); err != nil {
		return types.Created{}, err
	}

	id := uuid.NewString()
	start = time.Now()
	err = insert(work, tx, id, actor, key, email)
	if err = inv.command(work, "write", start, err); err != nil {
		return types.Created{}, err
	}
	if err := work.Err(); err != nil {
		return types.Created{}, err
	}
	start = time.Now()
	err = postgres.Commit(op, tx)
	_, cause := classify(err)
	inv.observe(op, "commit", start, err, cause)
	if err != nil {
		return types.Created{}, err
	}
	return types.Created{ID: id}, nil
}

func (inv Invitations) rollback(parent context.Context, tx pgx.Tx) {
	start := time.Now()
	if err := postgres.Rollback(parent, tx); !errors.Is(err, pgx.ErrTxClosed) {
		_, cause := classify(err)
		inv.observe(parent, "rollback", start, err, cause)
	}
}

func insert(work context.Context, tx pgx.Tx, id string, actor Actor, key, email string) error {
	if _, err := tx.Exec(work, `SET LOCAL lock_timeout='650ms'; SET LOCAL statement_timeout='750ms'`); err != nil {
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
	ctx, cancel := operationContext(parent, 450*time.Millisecond)
	defer cancel()
	conn, err := inv.acquire(ctx)
	if err != nil {
		return types.Invitation{}, err
	}
	defer conn.Release()
	var invitation types.Invitation
	start := time.Now()
	err = conn.QueryRow(ctx, `SELECT id, email FROM app.invitation
		WHERE tenant_id=$1 AND principal_id=$2 AND id=$3`, actor.TenantID, actor.PrincipalID, id).Scan(&invitation.ID, &invitation.Email)
	if err = inv.command(ctx, "read", start, err); err != nil {
		return types.Invitation{}, err
	}
	return invitation, nil
}
