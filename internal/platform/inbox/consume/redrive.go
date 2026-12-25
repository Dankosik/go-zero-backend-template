package inbox

import (
	"context"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/event"
)

var (
	// ErrQuarantineNotFound reports that no app.inbox_quarantine row exists for the given ID.
	ErrQuarantineNotFound = errors.New("inbox quarantine row not found")
	// ErrQuarantineClosed reports that a quarantine row is already resolved and cannot be redriven.
	ErrQuarantineClosed = errors.New("inbox quarantine row already closed")
)

// RedriveTx locks one open app.inbox_quarantine row under FOR UPDATE inside tx,
// validates its stored headers, payload digest, and event identity, applies it
// atomically (skipping apply when an identical inbox receipt already exists),
// ensures the deduplication receipt in app.inbox is present, and marks the
// quarantine row resolved_redriven. Any error leaves tx for the caller to roll back.
func RedriveTx(ctx context.Context, tx pgx.Tx, quarantineID uuid.UUID, apply Apply) error {
	if quarantineID == uuid.Nil() || apply == nil {
		return ErrConfig
	}
	if tx == nil {
		return ErrAccess
	}
	var (
		d        Delivery
		rawHdrs  []byte
		digest   string
		storedID string
		state    string
	)
	err := tx.QueryRow(ctx, `SELECT logical_consumer, stream, stream_generation, stream_sequence,
		subject, original_headers, original_payload, payload_sha256,
		coalesce(event_id::text, ''), resolution_state
		FROM app.inbox_quarantine WHERE quarantine_id = $1 FOR UPDATE`, quarantineID.String()).Scan(
		&d.LogicalConsumer, &d.Stream, &d.Generation, &d.Sequence,
		&d.Message.Subject, &rawHdrs, &d.Message.Data, &digest,
		&storedID, &state,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrQuarantineNotFound
	}
	if err != nil {
		return err
	}
	if state == "resolved_redriven" || state == "resolved_discarded" {
		return ErrQuarantineClosed
	}
	hdrs, err := event.UnmarshalHeader(rawHdrs)
	if err != nil {
		return ErrInvalid
	}
	d.Message.Header = hdrs
	id, err := event.Parse(d.Message)
	if err != nil || id.SHA256 != digest || (storedID != "" && id.ID != storedID) {
		return ErrInvalid
	}
	applied, err := Match(ctx, tx, d.LogicalConsumer, id)
	if err != nil {
		return err
	}
	if !applied {
		if err := apply(ctx, tx, d); err != nil {
			return err
		}
		if _, err := recordReceiptTx(ctx, tx, d, id); err != nil {
			return err
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE app.inbox_quarantine
		SET resolution_state = 'resolved_redriven', last_seen_at = clock_timestamp()
		WHERE quarantine_id = $1 AND resolution_state = $2`, quarantineID.String(), state)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrQuarantineClosed
	}
	return nil
}
