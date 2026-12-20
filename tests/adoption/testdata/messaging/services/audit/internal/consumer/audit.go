package consumer

import (
	"context"
	"errors"

	"example.com/backend/internal/platform/inbox"
	"example.com/backend/tests/adoption/testdata/messaging/internal/drafted"

	"github.com/jackc/pgx/v5"
)

func Apply(ctx context.Context, tx pgx.Tx, d inbox.Delivery) error {
	id, payload, err := drafted.Decode(d.Message)
	if err != nil {
		return err
	}
	return inbox.ApplyTx(ctx, tx, d, id, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO app.audit_entry
            (logical_consumer,event_id,draft_id,product_id,quantity,amount_minor,currency,offer_revision)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
			d.LogicalConsumer, id.ID, payload.GetDraftId(), payload.GetProductId(),
			payload.GetQuantity(), payload.GetAmountMinor(), payload.GetCurrency(), payload.GetOfferRevision())
		return err
	})
}

func Match(ctx context.Context, tx pgx.Tx, d inbox.Delivery) (bool, error) {
	id, payload, err := drafted.Decode(d.Message)
	if err != nil {
		return false, err
	}
	ok, err := inbox.Match(ctx, tx, d.LogicalConsumer, id)
	if err != nil || !ok {
		return false, err
	}
	err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.audit_entry
        WHERE logical_consumer=$1 AND event_id=$2 AND draft_id=$3 AND product_id=$4
        AND quantity=$5 AND amount_minor=$6 AND currency=$7 AND offer_revision=$8)`,
		d.LogicalConsumer, id.ID, payload.GetDraftId(), payload.GetProductId(),
		payload.GetQuantity(), payload.GetAmountMinor(), payload.GetCurrency(), payload.GetOfferRevision()).Scan(&ok)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, errors.New("mismatched audit outcome")
	}
	return true, nil
}
