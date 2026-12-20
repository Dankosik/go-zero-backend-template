package projection

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/inbox"
)

func (s *Store) Repair(ctx context.Context, logical string) (bool, error) {
	var handled bool
	err := inbox.Transact(ctx, s.pool, func(tx pgx.Tx) error {
		var d inbox.Delivery
		var consumer, eventID, entity string
		var revision int64
		err := tx.QueryRow(ctx, `SELECT c.logical_consumer, c.event_id::text, c.entity::text,
			c.revision, c.delivery FROM app.projection_changes c
			JOIN app.projection p USING (logical_consumer, entity)
			WHERE c.logical_consumer=$1 AND c.status='pending' AND c.revision-1=p.revision
			ORDER BY c.received_at, c.event_id LIMIT 1 FOR UPDATE OF c SKIP LOCKED`, logical).
			Scan(&consumer, &eventID, &entity, &revision, &d)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		id, payload, err := decode(d)
		if err != nil {
			return err
		}
		if d.LogicalConsumer != consumer || id.ID != eventID || id.Entity != entity || id.Revision != revision {
			return inbox.ErrConflict
		}
		err = pgx.BeginFunc(ctx, tx, func(sub pgx.Tx) error {
			return s.advance(ctx, sub, d, id, payload)
		})
		if errors.Is(err, inbox.ErrConflict) {
			if err := inbox.CaptureTx(ctx, tx, d, inbox.Conflict); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `UPDATE app.projection_changes SET status='conflict'
				WHERE logical_consumer=$1 AND event_id=$2`, consumer, eventID)
		}
		handled = err == nil
		return err
	})
	return handled && err == nil, err
}
