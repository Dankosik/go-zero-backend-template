package obligation

import (
	"bytes"
	"context"
	"errors"

	"example.com/backend/internal/platform/outbox"
	"example.com/backend/tests/adoption/testdata/messaging/internal/drafted"

	"github.com/jackc/pgx/v5"
)

var ErrInvalid = errors.New("publication binding invalid")

type reader interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func Check(ctx context.Context, db reader, jobID int64, pub outbox.PublishEventV1) error {
	if pub.Destination != drafted.Destination {
		return ErrInvalid
	}
	msg, err := pub.Message()
	if err != nil {
		return ErrInvalid
	}
	_, payload, err := drafted.Decode(msg)
	if err != nil {
		return ErrInvalid
	}
	var stored []byte
	err = db.QueryRow(ctx, `SELECT publication_binding FROM app.draft_request
        WHERE publication_job_id=$1 AND event_id=$2 AND draft_id=$3`,
		jobID, pub.EventID, payload.DraftId).Scan(&stored)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrInvalid
	}
	if err != nil {
		return err
	}
	binding := pub.Binding()
	if !bytes.Equal(stored, binding[:]) {
		return ErrInvalid
	}
	return nil
}
