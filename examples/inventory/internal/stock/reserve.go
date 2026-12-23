package stock

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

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
	if saved, found, err := s.lookupReservation(work, actor, req); err != nil || found {
		if err != nil {
			return Reservation{}, "", err
		}
		return saved, idempotency.OutcomeReplayed, nil
	}
	conn, err := s.acquire(work)
	if err != nil {
		return Reservation{}, "", err
	}
	result, err := postgres.Write(op, work, conn, s.writeResult, func(tx pgx.Tx) (reserveResult, bool, error) {
		res, changed, err := ReserveTx(work, tx, actor, req, s.Authorize)
		if err != nil {
			return reserveResult{}, false, err
		}
		if !changed {
			return reserveResult{reservation: res, outcome: idempotency.OutcomeReplayedRace}, false, nil
		}
		if s.AfterReserve != nil {
			if err := s.AfterReserve(work, tx, res); err != nil {
				return reserveResult{}, false, err
			}
		}
		return reserveResult{reservation: res, outcome: idempotency.OutcomeCreated}, true, nil
	})
	if err != nil {
		return Reservation{}, "", err
	}
	return result.reservation, result.outcome, nil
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
	id, err := uuid.NewV7()
	if err != nil {
		return Reservation{}, false, err
	}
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
	var createdAt time.Time
	err = sp.QueryRow(ctx, `INSERT INTO app.stock_reservation
		(tenant_id, reservation_id, order_id, principal_id, request_key, sku, quantity)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (tenant_id, principal_id, request_key) DO NOTHING
		RETURNING created_at`,
		actor.TenantID, id, req.OrderID, actor.PrincipalID, req.Key, req.SKU, req.Quantity).Scan(&createdAt)
	if errors.Is(err, pgx.ErrNoRows) {
		spDone = true
		if rbErr := sp.Rollback(ctx); rbErr != nil {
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
			spDone = true
			if rbErr := sp.Rollback(ctx); rbErr != nil {
				return Reservation{}, false, rbErr
			}
			return Reservation{}, false, ErrUnavailable
		}
		return Reservation{}, false, err
	}
	var remaining int64
	err = sp.QueryRow(ctx, `UPDATE app.stock_item
		SET available = available - $3
		WHERE tenant_id = $1 AND sku = $2 AND available >= $3
		RETURNING available`,
		actor.TenantID, req.SKU, req.Quantity).Scan(&remaining)
	if errors.Is(err, pgx.ErrNoRows) {
		spDone = true
		if rbErr := sp.Rollback(ctx); rbErr != nil {
			return Reservation{}, false, rbErr
		}
		return Reservation{}, false, ErrUnavailable
	}
	if err != nil {
		return Reservation{}, false, err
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

func (s Store) lookupReservation(ctx context.Context, actor Actor, req ReserveRequest) (Reservation, bool, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return Reservation{}, false, err
	}
	released := false
	defer func() {
		if !released {
			conn.Release()
		}
	}()
	start := time.Now()
	requested := Reservation{OrderID: req.OrderID, SKU: req.SKU, Quantity: req.Quantity, State: StateReserved}
	if err := s.Authorize(ctx, conn, actor, ActionReserve, requested); err != nil {
		released = true
		conn.Release()
		return Reservation{}, false, s.classifyAndObserve(ctx, "replay", start, err)
	}
	saved, err := queryReservationByKey(ctx, conn, actor.TenantID, actor.PrincipalID, req.Key)
	if errors.Is(err, pgx.ErrNoRows) {
		released = true
		conn.Release()
		return Reservation{}, false, nil
	}
	if err == nil {
		err = authorizeAndMatchReservation(ctx, conn, actor, req, saved, s.Authorize)
	}
	released = true
	conn.Release()
	if err := s.classifyAndObserve(ctx, "replay", start, err); err != nil {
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
		t := decidedAt.UTC()
		res.DecidedAt = &t
	}
	return res, nil
}
