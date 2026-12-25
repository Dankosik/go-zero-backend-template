package stock

import (
	"context"
	"errors"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
)

type reserveResult struct {
	reservation Reservation
	outcome     idempotency.Outcome
}

func (s Store) Reserve(parent context.Context, actor Actor, req ReserveRequest) (Reservation, idempotency.Outcome, error) {
	if !actor.Valid() || s.Authorize == nil {
		return Reservation{}, "", ErrForbidden
	}
	if err := validateReserveRequest(req); err != nil {
		return Reservation{}, "", err
	}
	if s.DB == nil {
		return Reservation{}, "", postgres.ErrTarget
	}
	parent = withOperationRef(parent, actor, ActionReserve, req.Key)
	op, cancel := correlation.OperationContext(parent, writeTimeout)
	defer cancel()
	work, stop := postgres.WorkContext(op, commitReserve)
	defer stop()

	db := s.db()
	conn, err := db.Acquire(work, acquireTimeout, slowAcquireThreshold)
	if err != nil {
		return Reservation{}, "", err
	}
	defer func() {
		if conn != nil {
			conn.Release()
		}
	}()

	saved, found, err := s.lookupReservation(work, db, conn, actor, req)
	if err != nil {
		recordInventoryReserveOutcome(parent, err)
		return Reservation{}, "", err
	}
	if found {
		idempotency.RecordOutcome(parent, string(ActionReserve), idempotency.OutcomeReplayed)
		return saved, idempotency.OutcomeReplayed, nil
	}
	writeConn := conn
	conn = nil
	result, err := postgres.Write(op, writeConn, commitReserve, db, func(ctx context.Context, tx pgx.Tx) (reserveResult, bool, error) {
		res, changed, err := ReserveTx(ctx, tx, actor, req, s.Authorize)
		if err != nil {
			return reserveResult{}, false, err
		}
		if !changed {
			return reserveResult{reservation: res, outcome: idempotency.OutcomeReplayedRace}, false, nil
		}
		if s.AfterReserve != nil {
			if err := s.AfterReserve(ctx, tx, res); err != nil {
				return reserveResult{}, false, err
			}
		}
		return reserveResult{reservation: res, outcome: idempotency.OutcomeCreated}, true, nil
	})
	if err != nil {
		recordInventoryReserveOutcome(parent, err)
		return Reservation{}, "", err
	}
	idempotency.RecordOutcome(parent, string(ActionReserve), result.outcome)
	return result.reservation, result.outcome, nil
}

func recordInventoryReserveOutcome(ctx context.Context, err error) {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		idempotency.RecordOutcome(ctx, string(ActionReserve), idempotency.OutcomeUnknown)
	case errors.Is(err, idempotency.ErrMismatch):
		idempotency.RecordOutcome(ctx, string(ActionReserve), idempotency.OutcomeMismatch)
	case errors.Is(err, ErrForbidden):
		idempotency.RecordOutcome(ctx, string(ActionReserve), idempotency.OutcomeDenied)
	case errors.Is(err, postgres.ErrCommitAborted):
		idempotency.RecordOutcome(ctx, string(ActionReserve), idempotency.OutcomeAborted)
	}
}

func ReserveTx(ctx context.Context, tx pgx.Tx, actor Actor, req ReserveRequest, authorize Authorizer) (Reservation, bool, error) {
	if !actor.Valid() || authorize == nil {
		return Reservation{}, false, ErrForbidden
	}
	if err := validateReserveRequest(req); err != nil {
		return Reservation{}, false, err
	}
	if tx == nil {
		return Reservation{}, false, postgres.ErrTarget
	}
	requested := Reservation{OrderID: req.OrderID, SKU: req.SKU, Quantity: req.Quantity, State: StateReserved}
	if err := authorize(ctx, tx, actor, ActionReserve, requested); err != nil {
		return Reservation{}, false, err
	}
	id := uuid.NewV7()
	sp, err := tx.Begin(ctx)
	if err != nil {
		return Reservation{}, false, err
	}
	var spDone bool
	defer func() {
		if !spDone {
			_ = postgres.Rollback(ctx, sp)
		}
	}()
	rollbackSP := func() error {
		if err := sp.Rollback(ctx); err != nil {
			return err
		}
		spDone = true
		return nil
	}
	var createdAt time.Time
	err = sp.QueryRow(ctx, `INSERT INTO app.stock_reservation
		(tenant_id, reservation_id, order_id, principal_id, request_key, sku, quantity)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (tenant_id, principal_id, request_key) DO NOTHING
		RETURNING created_at`,
		actor.TenantID, id, req.OrderID, actor.PrincipalID, req.Key, req.SKU, req.Quantity).Scan(&createdAt)
	if errors.Is(err, pgx.ErrNoRows) {
		if rbErr := rollbackSP(); rbErr != nil {
			return Reservation{}, false, rbErr
		}
		saved, err := replayReservationByKey(ctx, tx, actor, req, authorize)
		if err != nil {
			return Reservation{}, false, err
		}
		return saved, false, nil
	}
	if err != nil {
		if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg.Code == pgerrcode.ForeignKeyViolation {
			if rbErr := rollbackSP(); rbErr != nil {
				return Reservation{}, false, rbErr
			}
			return Reservation{}, false, ErrUnavailable
		}
		return Reservation{}, false, err
	}
	tag, err := sp.Exec(ctx, `UPDATE app.stock_item
		SET available = available - $3
		WHERE tenant_id = $1 AND sku = $2 AND available >= $3`,
		actor.TenantID, req.SKU, req.Quantity)
	if err != nil {
		return Reservation{}, false, err
	}
	if tag.RowsAffected() == 0 {
		if rbErr := rollbackSP(); rbErr != nil {
			return Reservation{}, false, rbErr
		}
		return Reservation{}, false, ErrUnavailable
	}
	if err := sp.Commit(ctx); err != nil {
		return Reservation{}, false, err
	}
	spDone = true
	return Reservation{
		ID:        id,
		OrderID:   req.OrderID,
		SKU:       req.SKU,
		Quantity:  req.Quantity,
		State:     StateReserved,
		CreatedAt: createdAt.UTC(),
	}, true, nil
}

func (s Store) lookupReservation(ctx context.Context, db postgres.Observer, conn *pgxpool.Conn, actor Actor, req ReserveRequest) (Reservation, bool, error) {
	start := time.Now()
	requested := Reservation{OrderID: req.OrderID, SKU: req.SKU, Quantity: req.Quantity, State: StateReserved}
	if err := s.Authorize(ctx, conn, actor, ActionReserve, requested); err != nil {
		conn.Release()
		return Reservation{}, false, db.Observe(ctx, "replay", start, err)
	}
	saved, err := queryReservationByKey(ctx, conn, actor.TenantID, actor.PrincipalID, req.Key)
	if errors.Is(err, pgx.ErrNoRows) {
		return Reservation{}, false, nil
	}
	if err == nil {
		err = authorizeAndMatchReservation(ctx, conn, actor, req, saved, s.Authorize)
	}
	conn.Release()
	if err := db.Observe(ctx, "replay", start, err); err != nil {
		return Reservation{}, false, err
	}
	return saved, true, nil
}

func replayReservationByKey(ctx context.Context, db idempotency.RowQuerier, actor Actor, req ReserveRequest, authorize Authorizer) (Reservation, error) {
	saved, err := queryReservationByKey(ctx, db, actor.TenantID, actor.PrincipalID, req.Key)
	if errors.Is(err, pgx.ErrNoRows) {
		return Reservation{}, idempotency.ErrUnresolved
	}
	if err != nil {
		return Reservation{}, err
	}
	if err := authorizeAndMatchReservation(ctx, db, actor, req, saved, authorize); err != nil {
		return Reservation{}, err
	}
	return saved, nil
}

func authorizeAndMatchReservation(ctx context.Context, db idempotency.RowQuerier, actor Actor, req ReserveRequest, saved Reservation, authorize Authorizer) error {
	if err := authorize(ctx, db, actor, ActionReserve, saved); err != nil {
		return err
	}
	if saved.OrderID != req.OrderID || saved.SKU != req.SKU || saved.Quantity != req.Quantity {
		return idempotency.ErrMismatch
	}
	return nil
}

func queryReservationByKey(ctx context.Context, db idempotency.RowQuerier, tenantID, principalID, key uuid.UUID) (Reservation, error) {
	return scanReservation(db.QueryRow(ctx, `SELECT r.reservation_id, r.order_id, r.sku, r.quantity, r.created_at,
		d.outcome, d.reason, d.evidence_ref, d.decided_at
		FROM app.stock_reservation r
		LEFT JOIN app.stock_reservation_decision d
		  ON d.tenant_id = r.tenant_id AND d.reservation_id = r.reservation_id
		WHERE r.tenant_id = $1 AND r.principal_id = $2 AND r.request_key = $3`,
		tenantID, principalID, key))
}

func queryReservationByID(ctx context.Context, db idempotency.RowQuerier, tenantID, reservationID uuid.UUID) (Reservation, error) {
	return scanReservation(db.QueryRow(ctx, `SELECT r.reservation_id, r.order_id, r.sku, r.quantity, r.created_at,
		d.outcome, d.reason, d.evidence_ref, d.decided_at
		FROM app.stock_reservation r
		LEFT JOIN app.stock_reservation_decision d
		  ON d.tenant_id = r.tenant_id AND d.reservation_id = r.reservation_id
		WHERE r.tenant_id = $1 AND r.reservation_id = $2`,
		tenantID, reservationID))
}

func scanReservation(row pgx.Row) (Reservation, error) {
	var res Reservation
	var outcome, reason, evidence *string
	var decidedAt *time.Time
	err := row.Scan(&res.ID, &res.OrderID, &res.SKU, &res.Quantity, &res.CreatedAt, &outcome, &reason, &evidence, &decidedAt)
	if err != nil {
		return Reservation{}, err
	}
	res.CreatedAt = res.CreatedAt.UTC()
	res.State = StateReserved
	if outcome != nil {
		switch Outcome(*outcome) {
		case OutcomeConfirmed:
			res.State = StateConfirmed
		case OutcomeReleased:
			res.State = StateReleased
		default:
			return Reservation{}, idempotency.ErrUnresolved
		}
		if reason == nil || evidence == nil || decidedAt == nil {
			return Reservation{}, idempotency.ErrUnresolved
		}
		res.Reason = Reason(*reason)
		res.EvidenceRef = *evidence
		res.DecidedAt = new(decidedAt.UTC())
	}
	return res, nil
}
