package projection

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/zeromicro/go-zero/core/logx"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
)

func (s *Store) Repair(ctx context.Context, logical string) (bool, error) {
	var found bool
	var blocked inbox.Reason
	err := inbox.Transact(ctx, s.pool, func(tx pgx.Tx) error {
		var raw []byte
		var eventID, entity string
		var revision int64
		err := tx.QueryRow(ctx, `SELECT c.event_id::text, c.entity::text,
			c.revision, c.delivery FROM app.projection_changes c
			JOIN app.projection p USING (logical_consumer, entity)
			WHERE c.logical_consumer=$1 AND c.status='pending' AND c.revision-1=p.revision
			ORDER BY c.received_at, c.event_id LIMIT 1 FOR UPDATE OF c SKIP LOCKED`, logical).
			Scan(&eventID, &entity, &revision, &raw)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		block := func(reason inbox.Reason) error {
			tag, err := tx.Exec(ctx, `UPDATE app.projection_changes SET status='conflict'
				WHERE logical_consumer=$1 AND event_id=$2`, logical, eventID)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return inbox.ErrConflict
			}
			blocked = reason
			return nil
		}
		d, ok := retainedDelivery(raw, logical)
		if !ok {
			return block(inbox.Conflict)
		}
		id, payload, err := decode(d)
		var reason inbox.Reason
		if err != nil {
			switch {
			case errors.Is(err, inbox.ErrInvalid):
				reason = inbox.Invalid
			case errors.Is(err, inbox.ErrIncompatible):
				reason = inbox.Incompatible
			default:
				return err
			}
			id, err = event.Parse(d.Message)
			if err != nil {
				return block(reason)
			}
		}
		if id.ID != eventID || id.Entity != entity || id.Revision != revision {
			return block(inbox.Conflict)
		}
		if reason == "" {
			if _, err := inbox.MatchQuarantine(ctx, tx, d); err != nil {
				if errors.Is(err, inbox.ErrConflict) {
					return block(inbox.Conflict)
				}
				return err
			}
			err = pgx.BeginFunc(ctx, tx, func(sub pgx.Tx) error {
				return s.advance(ctx, sub, d, id, payload)
			})
			if !errors.Is(err, inbox.ErrConflict) {
				return err
			}
			reason = inbox.Conflict
		}
		if err := inbox.CaptureTx(ctx, tx, d, reason); err != nil {
			if errors.Is(err, inbox.ErrQuarantineMismatch) {
				return block(inbox.Conflict)
			}
			return err
		}
		return block(reason)
	})
	if err == nil && blocked != "" {
		logx.WithContext(ctx).Errorw("projection_repair_blocked", logx.Field("reason", blocked))
	}
	return found && err == nil, err
}
