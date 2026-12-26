package projection

import (
	"context"
	"errors"
	"log/slog"
	"uuid"

	"github.com/jackc/pgx/v5"

	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
)

var ErrPending = errors.New("projection predecessor pending")

func (s *Store) Redrive(ctx context.Context, caseID uuid.UUID) error {
	return inbox.Transact(ctx, s.pool, func(tx pgx.Tx) error {
		return inbox.RedriveTx(ctx, tx, caseID, func(ctx context.Context, tx pgx.Tx, d inbox.Delivery) error {
			if err := s.Apply(ctx, tx, d); err != nil {
				return err
			}
			applied, err := s.Match(ctx, tx, d)
			if err != nil {
				return err
			}
			if !applied {
				return ErrPending
			}
			return nil
		})
	})
}

type pendingChange struct {
	eventID  string
	entity   string
	revision int64
	raw      []byte
}

func (s *Store) Repair(ctx context.Context, logical string) (bool, error) {
	var found bool
	var blocked inbox.Reason
	err := inbox.Transact(ctx, s.pool, func(tx pgx.Tx) error {
		var item pendingChange
		err := tx.QueryRow(ctx, `SELECT c.event_id::text, c.entity::text,
			c.revision, c.delivery FROM app.projection_changes c
			JOIN app.projection p USING (logical_consumer, entity)
			WHERE c.logical_consumer=$1 AND c.status='pending' AND c.revision-1=p.revision
			ORDER BY c.received_at, c.event_id LIMIT 1 FOR UPDATE OF c SKIP LOCKED`, logical).
			Scan(&item.eventID, &item.entity, &item.revision, &item.raw)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		blocked, err = s.repairChange(ctx, tx, logical, item)
		return err
	})
	if err == nil && blocked != "" {
		slog.ErrorContext(ctx, "projection_repair_blocked", slog.String("reason", string(blocked)))
	}
	return found && err == nil, err
}

func (s *Store) repairChange(ctx context.Context, tx pgx.Tx, logical string, item pendingChange) (inbox.Reason, error) {
	block := func(reason inbox.Reason) (inbox.Reason, error) {
		tag, err := tx.Exec(ctx, `UPDATE app.projection_changes SET status='conflict'
			WHERE logical_consumer=$1 AND event_id=$2`, logical, item.eventID)
		if err != nil {
			return "", err
		}
		if tag.RowsAffected() != 1 {
			return "", inbox.ErrConflict
		}
		return reason, nil
	}
	d, ok := retainedDelivery(item.raw, logical)
	if !ok {
		return block(inbox.Conflict)
	}
	pending, err := decodePending(d)
	if err != nil {
		return "", err
	}
	if !pending.parsed {
		return block(pending.reason)
	}
	if pending.id.ID != item.eventID || pending.id.Entity != item.entity || pending.id.Revision != item.revision {
		return block(inbox.Conflict)
	}
	reason := pending.reason
	if reason == "" {
		if _, err := inbox.MatchQuarantine(ctx, tx, d); err != nil {
			if errors.Is(err, inbox.ErrConflict) {
				return block(inbox.Conflict)
			}
			return "", err
		}
		err = pgx.BeginFunc(ctx, tx, func(sub pgx.Tx) error {
			return s.advance(ctx, sub, d, pending.id, pending.payload)
		})
		if !errors.Is(err, inbox.ErrConflict) {
			return "", err
		}
		reason = inbox.Conflict
	}
	if err := inbox.CaptureTx(ctx, tx, d, reason); err != nil {
		if errors.Is(err, inbox.ErrQuarantineMismatch) {
			return block(inbox.Conflict)
		}
		return "", err
	}
	return block(reason)
}

type pendingDelivery struct {
	id      event.Identity
	payload *v1.OrderDrafted
	reason  inbox.Reason
	parsed  bool
}

func decodePending(d inbox.Delivery) (pendingDelivery, error) {
	id, payload, err := decode(d)
	if err == nil {
		return pendingDelivery{id: id, payload: payload, parsed: true}, nil
	}
	var reason inbox.Reason
	switch {
	case errors.Is(err, inbox.ErrInvalid):
		reason = inbox.Invalid
	case errors.Is(err, inbox.ErrIncompatible):
		reason = inbox.Incompatible
	default:
		return pendingDelivery{}, err
	}
	id, parseErr := event.Parse(d.Message)
	return pendingDelivery{id: id, reason: reason, parsed: parseErr == nil}, nil
}
