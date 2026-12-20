package inbox

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"example.com/backend/internal/platform/event"

	"github.com/jackc/pgx/v5"
)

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
	digest := fmt.Sprintf("%x", sha256.Sum256(d.Message.Data))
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
		return errors.New("inconsistent delivery at quarantine coordinates")
	}
	return nil
}
