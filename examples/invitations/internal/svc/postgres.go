package svc

import (
	"context"
	"errors"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/types"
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

func (inv Invitations) db() postgres.Observer {
	return postgres.Observer{
		Pool:     inv.DB,
		Message:  "invitations postgres",
		MapError: mapError,
	}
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
	if err := inv.db().Observe(ctx, "schema", start, err); err != nil {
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
	if err == nil && inv.DeliveryAccessSQL != "" {
		err = inv.DB.QueryRow(ctx, inv.DeliveryAccessSQL).Scan(&ready)
		if err == nil && !ready {
			err = postgres.ErrTarget
		}
	}
	return inv.db().Observe(ctx, "ready", start, err)
}

type createResult struct {
	created types.Created
	outcome idempotency.Outcome
}

func (inv Invitations) Create(parent context.Context, actor Actor, key, email string) (types.Created, idempotency.Outcome, error) {
	if !actor.valid() {
		return types.Created{}, "", ErrForbidden
	}
	scope := idempotency.Scope{TenantID: actor.TenantID, PrincipalID: actor.PrincipalID, Operation: string(CreateInvitation), Key: key}
	if correlation.OperationRef(parent) == "" {
		parent = correlation.WithOperationRef(parent, scope.Ref())
	}
	op, cancel := correlation.OperationContext(parent, writeTimeout)
	defer cancel()
	work, stop := postgres.WorkContext(op, commitReserve)
	defer stop()

	db := inv.db()
	conn, err := db.Acquire(work, acquireTimeout, slowAcquireThreshold)
	if err != nil {
		return types.Created{}, "", err
	}
	defer conn.Release()

	if saved, found, err := inv.lookup(work, db, conn, actor, scope, email); err != nil || found {
		if err != nil {
			recordInvitationOutcome(parent, err)
			return types.Created{}, "", err
		}
		idempotency.RecordOutcome(parent, string(CreateInvitation), idempotency.OutcomeReplayed)
		return saved, idempotency.OutcomeReplayed, nil
	}
	result, err := postgres.Write(op, conn, commitReserve, db, func(ctx context.Context, tx pgx.Tx) (createResult, bool, error) {
		return inv.save(ctx, db, tx, actor, scope, email)
	})
	if err != nil {
		recordInvitationOutcome(parent, err)
		return types.Created{}, "", err
	}
	idempotency.RecordOutcome(parent, string(CreateInvitation), result.outcome)
	return result.created, result.outcome, nil
}

func recordInvitationOutcome(ctx context.Context, err error) {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		idempotency.RecordOutcome(ctx, string(CreateInvitation), idempotency.OutcomeUnknown)
	case errors.Is(err, idempotency.ErrMismatch):
		idempotency.RecordOutcome(ctx, string(CreateInvitation), idempotency.OutcomeMismatch)
	case errors.Is(err, ErrInProgress):
		idempotency.RecordOutcome(ctx, string(CreateInvitation), idempotency.OutcomeInProgress)
	case errors.Is(err, ErrReplayDenied), errors.Is(err, ErrForbidden):
		idempotency.RecordOutcome(ctx, string(CreateInvitation), idempotency.OutcomeDenied)
	case errors.Is(err, postgres.ErrCommitAborted):
		idempotency.RecordOutcome(ctx, string(CreateInvitation), idempotency.OutcomeAborted)
	}
}

func (inv Invitations) save(ctx context.Context, db postgres.Observer, tx pgx.Tx, actor Actor, scope idempotency.Scope, email string) (createResult, bool, error) {
	if err := RecheckCreateTx(ctx, tx, actor); err != nil {
		return createResult{}, false, err
	}
	created := types.Created{ID: uuid.New().String()}
	candidate, err := receipt(created, email)
	if err != nil {
		return createResult{}, false, err
	}
	saved, inserted, err := idempotency.SaveTx(ctx, tx, scope, candidate)
	if err != nil {
		return createResult{}, false, err
	}
	if !inserted {
		replayStart := time.Now()
		winner, err := replay(ctx, tx, actor, saved, email)
		if err != nil {
			return createResult{}, false, err
		}
		_ = db.Observe(ctx, "replay", replayStart, nil)
		return createResult{created: winner, outcome: idempotency.OutcomeReplayedRace}, false, nil
	}
	tag, err := tx.Exec(ctx, `INSERT INTO app.invitations (id, team_id, created_by, email)
		VALUES ($1, $2, $3, $4)`, created.ID, actor.TenantID, actor.PrincipalID, email)
	if err != nil {
		return createResult{}, false, err
	}
	if tag.RowsAffected() != 1 {
		return createResult{}, false, postgres.ErrTarget
	}
	if inv.AfterCreate != nil {
		if err := inv.AfterCreate(ctx, tx, created.ID); err != nil {
			return createResult{}, false, err
		}
	}
	return createResult{created: created, outcome: idempotency.OutcomeCreated}, true, nil
}
