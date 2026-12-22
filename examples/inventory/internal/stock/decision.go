package stock

import (
	"context"
	"errors"
	"time"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"

	"github.com/jackc/pgx/v5"
)

func (s Store) Confirm(parent context.Context, actor Actor, req DecisionRequest) (Decision, error) {
	return s.decide(parent, actor, OutcomeConfirmed, req)
}

func (s Store) Release(parent context.Context, actor Actor, req DecisionRequest) (Decision, error) {
	return s.decide(parent, actor, OutcomeReleased, req)
}

func ConfirmTx(ctx context.Context, tx pgx.Tx, actor Actor, req DecisionRequest, authorize Authorizer) (Decision, bool, error) {
	return decideTx(ctx, tx, actor, OutcomeConfirmed, req, authorize)
}

func ReleaseTx(ctx context.Context, tx pgx.Tx, actor Actor, req DecisionRequest, authorize Authorizer) (Decision, bool, error) {
	return decideTx(ctx, tx, actor, OutcomeReleased, req, authorize)
}

func decisionAction(outcome Outcome) Action {
	if outcome == OutcomeConfirmed {
		return ActionConfirm
	}
	return ActionRelease
}

func (s Store) decide(parent context.Context, actor Actor, outcome Outcome, req DecisionRequest) (Decision, error) {
	if !actor.Valid() || s.Authorize == nil {
		return Decision{}, ErrForbidden
	}
	if err := validateDecisionRequest(outcome, req); err != nil {
		return Decision{}, err
	}
	if s.DB == nil {
		return Decision{}, postgres.ErrTarget
	}
	action := decisionAction(outcome)
	parent = withOperationRef(parent, actor, action, req.Key)
	op, cancel := local.OperationContext(parent, writeTimeout)
	defer cancel()
	work, stop := postgres.WorkContext(op, commitReserve)
	defer stop()
	if saved, found, err := s.lookupDecision(work, actor, outcome, req); err != nil || found {
		if err != nil {
			return Decision{}, err
		}
		return saved, nil
	}
	conn, err := s.acquire(work)
	if err != nil {
		return Decision{}, err
	}
	return postgres.Write(op, work, conn, s.writeResult, func(tx pgx.Tx) (Decision, bool, error) {
		dec, changed, err := decideTx(work, tx, actor, outcome, req, s.Authorize)
		if err != nil {
			return Decision{}, false, err
		}
		if changed && s.AfterDecision != nil {
			if err := s.AfterDecision(work, tx, dec); err != nil {
				return Decision{}, false, err
			}
		}
		return dec, changed, nil
	})
}

func decideTx(ctx context.Context, tx pgx.Tx, actor Actor, outcome Outcome, req DecisionRequest, authorize Authorizer) (Decision, bool, error) {
	if !actor.Valid() || authorize == nil {
		return Decision{}, false, ErrForbidden
	}
	if err := validateDecisionRequest(outcome, req); err != nil {
		return Decision{}, false, err
	}
	if tx == nil {
		return Decision{}, false, postgres.ErrTarget
	}
	action := decisionAction(outcome)
	if saved, found, err := lookupDecisionByKey(ctx, tx, actor, outcome, action, req, authorize); err != nil || found {
		return saved, false, err
	}
	if err := authorize(ctx, tx, actor, action, Reservation{}); err != nil {
		return Decision{}, false, err
	}
	target, err := loadAuthorizedTarget(ctx, tx, actor, action, req, authorize)
	if err != nil {
		return Decision{}, false, err
	}
	var decidedAt time.Time
	if outcome == OutcomeConfirmed {
		err = tx.QueryRow(ctx, `INSERT INTO app.stock_reservation_decision
			(tenant_id, reservation_id, principal_id, request_key, outcome, reason, evidence_ref)
			VALUES ($1, $2, $3, $4, 'confirmed', $5, $6)
			ON CONFLICT DO NOTHING
			RETURNING decided_at`,
			actor.TenantID, req.ReservationID, actor.PrincipalID, req.Key, string(req.Reason), req.EvidenceRef).Scan(&decidedAt)
	} else {
		err = tx.QueryRow(ctx, `WITH closed AS (
			INSERT INTO app.stock_reservation_decision
				(tenant_id, reservation_id, principal_id, request_key, outcome, reason, evidence_ref)
			VALUES ($1, $2, $3, $4, 'released', $5, $6)
			ON CONFLICT DO NOTHING
			RETURNING tenant_id, reservation_id, decided_at
		)
		UPDATE app.stock_item i
		SET available = i.available + r.quantity
		FROM closed c
		JOIN app.stock_reservation r
		  ON r.tenant_id = c.tenant_id AND r.reservation_id = c.reservation_id
		WHERE i.tenant_id = r.tenant_id AND i.sku = r.sku
		RETURNING c.decided_at`,
			actor.TenantID, req.ReservationID, actor.PrincipalID, req.Key, string(req.Reason), req.EvidenceRef).Scan(&decidedAt)
	}
	if err == nil {
		return Decision{
			ReservationID: req.ReservationID,
			OrderID:       target.OrderID,
			Outcome:       outcome,
			Reason:        req.Reason,
			EvidenceRef:   req.EvidenceRef,
			DecidedAt:     decidedAt.UTC(),
			Replayed:      false,
		}, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Decision{}, false, err
	}
	if saved, found, err := lookupDecisionByKey(ctx, tx, actor, outcome, action, req, authorize); err != nil || found {
		return saved, false, err
	}
	saved, found, err := resolveExistingDecision(ctx, tx, actor, outcome, req, target)
	if err != nil {
		return Decision{}, false, err
	}
	if !found {
		return Decision{}, false, idempotency.ErrUnresolved
	}
	return saved, false, nil
}

func (s Store) lookupDecision(ctx context.Context, actor Actor, outcome Outcome, req DecisionRequest) (Decision, bool, error) {
	conn, err := s.acquire(ctx)
	if err != nil {
		return Decision{}, false, err
	}
	released := false
	defer func() {
		if !released {
			conn.Release()
		}
	}()
	start := time.Now()
	action := decisionAction(outcome)
	saved, found, err := lookupDecisionByKey(ctx, conn, actor, outcome, action, req, s.Authorize)
	if err == nil && !found {
		err = s.Authorize(ctx, conn, actor, action, Reservation{})
		if err == nil {
			var target Reservation
			target, err = loadAuthorizedTarget(ctx, conn, actor, action, req, s.Authorize)
			if err == nil && target.State != StateReserved {
				saved, err = matchClosedReservation(outcome, req, target)
				if err == nil {
					found = true
				}
			}
		}
	}
	released = true
	conn.Release()
	if err != nil {
		return Decision{}, false, s.classifyAndObserve(ctx, "replay", start, err)
	}
	if found {
		s.observe(ctx, "replay", time.Since(start), nil, "none")
		return saved, true, nil
	}
	return Decision{}, false, nil
}

func lookupDecisionByKey(ctx context.Context, db idempotency.RowQuerier, actor Actor, outcome Outcome, action Action, req DecisionRequest, authorize Authorizer) (Decision, bool, error) {
	var savedRes Reservation
	var savedReason, savedEvidence string
	var decidedAt time.Time
	err := db.QueryRow(ctx, `SELECT r.reservation_id, r.order_id, r.sku, r.quantity, r.created_at,
		d.reason, d.evidence_ref, d.decided_at
		FROM app.stock_reservation_decision d
		JOIN app.stock_reservation r
		  ON r.tenant_id = d.tenant_id AND r.reservation_id = d.reservation_id
		WHERE d.tenant_id = $1 AND d.principal_id = $2 AND d.outcome = $3 AND d.request_key = $4`,
		actor.TenantID, actor.PrincipalID, string(outcome), req.Key).
		Scan(&savedRes.ID, &savedRes.OrderID, &savedRes.SKU, &savedRes.Quantity, &savedRes.CreatedAt,
			&savedReason, &savedEvidence, &decidedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Decision{}, false, nil
	}
	if err != nil {
		return Decision{}, false, err
	}
	savedRes.CreatedAt = savedRes.CreatedAt.UTC()
	decidedUTC := decidedAt.UTC()
	if outcome == OutcomeConfirmed {
		savedRes.State = StateConfirmed
	} else {
		savedRes.State = StateReleased
	}
	savedRes.Reason = Reason(savedReason)
	savedRes.EvidenceRef = savedEvidence
	savedRes.DecidedAt = &decidedUTC
	if err := authorize(ctx, db, actor, action, savedRes); err != nil {
		return Decision{}, false, err
	}
	if savedRes.ID != req.ReservationID || savedRes.OrderID != req.OrderID ||
		savedRes.Reason != req.Reason || savedRes.EvidenceRef != req.EvidenceRef {
		return Decision{}, false, idempotency.ErrMismatch
	}
	return Decision{
		ReservationID: savedRes.ID,
		OrderID:       savedRes.OrderID,
		Outcome:       outcome,
		Reason:        savedRes.Reason,
		EvidenceRef:   savedRes.EvidenceRef,
		DecidedAt:     decidedUTC,
		Replayed:      true,
	}, true, nil
}

func loadAuthorizedTarget(ctx context.Context, db idempotency.RowQuerier, actor Actor, action Action, req DecisionRequest, authorize Authorizer) (Reservation, error) {
	target, err := queryReservationByID(ctx, db, actor.TenantID, req.ReservationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Reservation{}, ErrNotFound
	}
	if err != nil {
		return Reservation{}, err
	}
	if err := authorize(ctx, db, actor, action, target); err != nil {
		if errors.Is(err, ErrForbidden) {
			return Reservation{}, ErrNotFound
		}
		return Reservation{}, err
	}
	if target.OrderID != req.OrderID {
		return Reservation{}, ErrNotFound
	}
	return target, nil
}

func matchClosedReservation(outcome Outcome, req DecisionRequest, target Reservation) (Decision, error) {
	var savedOutcome Outcome
	switch target.State {
	case StateConfirmed:
		savedOutcome = OutcomeConfirmed
	case StateReleased:
		savedOutcome = OutcomeReleased
	default:
		return Decision{}, idempotency.ErrUnresolved
	}
	if target.DecidedAt == nil {
		return Decision{}, idempotency.ErrUnresolved
	}
	if savedOutcome != outcome {
		if savedOutcome == OutcomeConfirmed {
			return Decision{}, ErrAlreadyConfirmed
		}
		return Decision{}, ErrAlreadyReleased
	}
	if target.Reason != req.Reason || target.EvidenceRef != req.EvidenceRef {
		return Decision{}, ErrDecisionConflict
	}
	return Decision{
		ReservationID: req.ReservationID,
		OrderID:       target.OrderID,
		Outcome:       outcome,
		Reason:        target.Reason,
		EvidenceRef:   target.EvidenceRef,
		DecidedAt:     target.DecidedAt.UTC(),
		Replayed:      true,
	}, nil
}

func resolveExistingDecision(ctx context.Context, db idempotency.RowQuerier, actor Actor, outcome Outcome, req DecisionRequest, target Reservation) (Decision, bool, error) {
	var savedOutcome, savedReason, savedEvidence string
	var decidedAt time.Time
	err := db.QueryRow(ctx, `SELECT outcome, reason, evidence_ref, decided_at
		FROM app.stock_reservation_decision
		WHERE tenant_id = $1 AND reservation_id = $2`,
		actor.TenantID, req.ReservationID).Scan(&savedOutcome, &savedReason, &savedEvidence, &decidedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Decision{}, false, nil
	}
	if err != nil {
		return Decision{}, false, err
	}
	if Outcome(savedOutcome) != outcome {
		switch Outcome(savedOutcome) {
		case OutcomeConfirmed:
			return Decision{}, false, ErrAlreadyConfirmed
		case OutcomeReleased:
			return Decision{}, false, ErrAlreadyReleased
		default:
			return Decision{}, false, idempotency.ErrUnresolved
		}
	}
	if Reason(savedReason) != req.Reason || savedEvidence != req.EvidenceRef {
		return Decision{}, false, ErrDecisionConflict
	}
	return Decision{
		ReservationID: req.ReservationID,
		OrderID:       target.OrderID,
		Outcome:       outcome,
		Reason:        Reason(savedReason),
		EvidenceRef:   savedEvidence,
		DecidedAt:     decidedAt.UTC(),
		Replayed:      true,
	}, true, nil
}
