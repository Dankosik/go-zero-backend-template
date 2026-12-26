package inbox

import (
	"context"
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/event"
)

var (
	ErrQuarantineNotFound = errors.New("inbox quarantine row not found")
	ErrQuarantineClosed   = errors.New("inbox quarantine row already closed")
)

func RedriveTx(ctx context.Context, tx pgx.Tx, quarantineID uuid.UUID, apply Apply) error {
	if quarantineID == uuid.Nil() || apply == nil {
		return ErrConfig
	}
	if tx == nil {
		return ErrAccess
	}
	target, err := loadOpenQuarantineForUpdate(ctx, tx, quarantineID)
	if err != nil {
		return err
	}
	d, id := target.delivery, target.identity
	ctx, span := d.Message.StartRetryAttempt(ctx, "inbox.redrive")
	defer span.End()
	inserted, err := recordReceiptTx(ctx, tx, d, id)
	if err != nil {
		return err
	}
	if inserted {
		claim := &redriveClaim{tx: tx, consumer: d.LogicalConsumer, identity: id}
		ctx = context.WithValue(ctx, redriveKey{}, claim)
		if err := apply(ctx, tx, d); err != nil {
			return err
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE app.inbox_quarantine
		SET resolution_state = 'resolved_redriven', last_seen_at = clock_timestamp()
		WHERE quarantine_id = $1 AND resolution_state = $2`, quarantineID.String(), target.state)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrQuarantineClosed
	}
	return nil
}

type redriveKey struct{}

type redriveClaim struct {
	tx       pgx.Tx
	consumer string
	identity event.Identity
}

func pendingRedrive(ctx context.Context, db RowQuerier, consumer string, id event.Identity) *redriveClaim {
	claim, _ := ctx.Value(redriveKey{}).(*redriveClaim)
	if claim != nil && claim.tx != nil && claim.tx == db && claim.consumer == consumer && claim.identity == id {
		return claim
	}
	return nil
}

type redriveTarget struct {
	delivery Delivery
	identity event.Identity
	state    string
}

func loadOpenQuarantineForUpdate(ctx context.Context, tx pgx.Tx, quarantineID uuid.UUID) (redriveTarget, error) {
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
		return redriveTarget{}, ErrQuarantineNotFound
	}
	if err != nil {
		return redriveTarget{}, err
	}
	if state != "investigating" {
		return redriveTarget{}, ErrQuarantineClosed
	}
	hdrs, err := event.UnmarshalHeader(rawHdrs)
	if err != nil {
		return redriveTarget{}, ErrInvalid
	}
	d.Message.Header = hdrs
	id, err := event.Parse(d.Message)
	if err != nil || id.SHA256 != digest || (storedID != "" && id.ID != storedID) {
		return redriveTarget{}, ErrInvalid
	}
	return redriveTarget{delivery: d, identity: id, state: state}, nil
}
