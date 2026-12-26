package inbox

import (
	"context"
	"errors"
	"log/slog"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/event"
)

var (
	ErrConflict     = errors.New("inbox identity conflict")
	ErrInvalid      = event.ErrInvalid
	ErrIncompatible = event.ErrUnsupported
)

type Delivery struct {
	LogicalConsumer string        `json:"LogicalConsumer"`
	Stream          string        `json:"Stream"`
	Generation      string        `json:"Generation"`
	Sequence        uint64        `json:"Sequence"`
	Message         event.Message `json:"Message"`
	Final           bool          `json:"Final"`
}

type Apply func(context.Context, pgx.Tx, Delivery) error

func Handle[T any](decode func(event.Message) (event.Identity, T, error), effect func(context.Context, pgx.Tx, Delivery, event.Identity, T) error) Apply {
	return func(ctx context.Context, tx pgx.Tx, d Delivery) error {
		id, fact, err := decode(d.Message)
		if err != nil {
			return err
		}
		return ApplyTx(ctx, tx, d, id, func(ctx context.Context, tx pgx.Tx) error {
			return effect(ctx, tx, d, id, fact)
		})
	}
}

func ApplyTx(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity, effect func(context.Context, pgx.Tx) error) error {
	if claim := pendingRedrive(ctx, tx, d.LogicalConsumer, id); claim != nil {
		claim.tx = nil
		return effect(ctx, tx)
	}
	inserted, err := recordReceiptTx(ctx, tx, d, id)
	if err != nil {
		return err
	}
	if inserted {
		return effect(ctx, tx)
	}
	deliveryLogger(d).InfoContext(ctx, "inbox_duplicate")
	return nil
}

func deliveryLogger(d Delivery) *slog.Logger {
	return slog.Default().With(
		slog.String("logical_consumer", d.LogicalConsumer),
		slog.String("stream", d.Stream),
		slog.String("stream_generation", d.Generation),
		slog.Uint64("sequence", d.Sequence))
}

func recordReceiptTx(ctx context.Context, tx pgx.Tx, d Delivery, id event.Identity) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO app.inbox
        (logical_consumer, event_id, subject, ce_source, ce_type, ce_subject,
        ce_time_raw, ce_dataschema, ce_entityrevision, ce_causationid, payload_sha256,
        stream, stream_generation, stream_sequence)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
        ON CONFLICT (logical_consumer, event_id) DO NOTHING`,
		d.LogicalConsumer, id.ID, id.Subject, id.Source, id.Type, id.Entity,
		id.TimeRaw, id.Schema, id.Revision, id.CausationID, id.SHA256,
		d.Stream, d.Generation, d.Sequence)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 1 {
		return true, nil
	}
	found, err := Match(ctx, tx, d.LogicalConsumer, id)
	if err != nil {
		return false, err
	}
	if !found {
		return false, pgx.ErrNoRows
	}
	return false, nil
}

type RowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func Match(ctx context.Context, db RowQuerier, logicalConsumer string, id event.Identity) (bool, error) {
	if pendingRedrive(ctx, db, logicalConsumer, id) != nil {
		return false, nil
	}
	var saved event.Identity
	err := db.QueryRow(ctx, `SELECT event_id::text, subject, ce_source, ce_type, ce_subject,
        ce_time_raw, ce_dataschema, ce_entityrevision, ce_causationid, payload_sha256
        FROM app.inbox WHERE logical_consumer=$1 AND event_id=$2`, logicalConsumer, id.ID).
		Scan(&saved.ID, &saved.Subject, &saved.Source, &saved.Type, &saved.Entity,
			&saved.TimeRaw, &saved.Schema, &saved.Revision, &saved.CausationID, &saved.SHA256)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if saved != id {
		return false, ErrConflict
	}
	return true, nil
}
