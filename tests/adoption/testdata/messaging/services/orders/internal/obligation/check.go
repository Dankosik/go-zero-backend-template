package obligation

import (
	"bytes"
	"context"
	"errors"

	"example.com/backend/internal/platform/outbox"
	"example.com/backend/tests/adoption/testdata/messaging/internal/drafted"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrInvalid = errors.New("publication binding invalid")

const bindingSQL = `SELECT publication_binding FROM app.draft_request
        WHERE publication_job_id=$1 AND event_id=$2 AND draft_id=$3`

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, bindingSQL+" LIMIT 0", nil, nil, nil)
	return err
}

type reader interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func Check(ctx context.Context, db reader, jobID int64, pub outbox.PublishEventV1) error {
	if pub.Destination != drafted.Destination {
		return ErrInvalid
	}
	payload, err := drafted.DecodePublication(pub)
	if err != nil {
		return ErrInvalid
	}
	var stored []byte
	err = db.QueryRow(ctx, bindingSQL, jobID, pub.EventID, payload.DraftId).Scan(&stored)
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
