package inbox

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/event"
)

var ErrQuarantineMismatch = errors.New("inconsistent delivery at quarantine coordinates")

type Reason string

const (
	Invalid      Reason = "invalid"
	Incompatible Reason = "incompatible"
	Conflict     Reason = "conflict"
	Exhausted    Reason = "exhausted"
	Missing      Reason = "missing"
)

func CaptureTx(ctx context.Context, tx pgx.Tx, d Delivery, reason Reason) error {
	var class string
	switch reason {
	case Invalid:
		class = "permanent"
	case Incompatible, Conflict:
		class = string(reason)
	case Exhausted:
		class = "transient"
	case Missing:
		class = "unresolved"
	default:
		return errors.New("invalid quarantine reason")
	}
	headers, err := event.MarshalHeader(d.Message.Header)
	if err != nil {
		return err
	}
	digest := d.Message.PayloadSHA256()
	tag, err := tx.Exec(ctx, `INSERT INTO app.inbox_quarantine AS q
        (logical_consumer, stream, stream_generation, stream_sequence, subject,
         original_headers, original_payload, payload_sha256, event_id, failure_class, failure_code)
        VALUES ($1,$2,$3,$4,$5,$6,coalesce($7::bytea,''::bytea),$8,NULLIF($9,'')::uuid,$10,$11)
        ON CONFLICT (logical_consumer, stream, stream_generation, stream_sequence)
        DO UPDATE SET last_seen_at=clock_timestamp(), attempt_count=q.attempt_count+1
        WHERE q.subject=excluded.subject AND q.original_headers=excluded.original_headers
          AND q.original_payload=excluded.original_payload AND q.payload_sha256=excluded.payload_sha256`,
		d.LogicalConsumer, d.Stream, d.Generation, d.Sequence, d.Message.Subject,
		headers, d.Message.Data, digest, event.ExtractID(d.Message), class, string(reason))
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrQuarantineMismatch
	}
	return nil
}

func MatchQuarantine(ctx context.Context, db RowQuerier, d Delivery) (bool, error) {
	headers, err := event.MarshalHeader(d.Message.Header)
	if err != nil {
		return false, err
	}
	var same bool
	err = db.QueryRow(ctx, `SELECT subject=$5 AND original_headers=$6 AND original_payload=coalesce($7::bytea,''::bytea)
		AND payload_sha256=encode(sha256(original_payload),'hex') FROM app.inbox_quarantine
		WHERE logical_consumer=$1 AND stream=$2 AND stream_generation=$3 AND stream_sequence=$4`,
		d.LogicalConsumer, d.Stream, d.Generation, d.Sequence, d.Message.Subject, headers, d.Message.Data).Scan(&same)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !same {
		return false, ErrConflict
	}
	return true, nil
}
