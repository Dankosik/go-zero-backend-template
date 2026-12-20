package expiry

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"example.com/backend/internal/platform/event"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
)

type DraftExpiryCheck struct {
	TenantID string `json:"tenant_id"`
	DraftID  string `json:"draft_id"`
	Revision int64  `json:"revision"`
}

func (DraftExpiryCheck) Kind() string { return "order_draft_expiry_v1" }

var (
	ErrSchedule = errors.New("expiry_schedule_failed")
	ErrChange   = errors.New("draft_change_failed")
)

func Schedule(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], check DraftExpiryCheck, deadline time.Time) error {
	if check.TenantID == "" || check.DraftID == "" || check.Revision < 1 || deadline.IsZero() {
		return ErrSchedule
	}
	opts := &river.InsertOpts{ScheduledAt: deadline}
	if parent := event.Traceparent(ctx); parent != "" {
		opts.Metadata, _ = json.Marshal(map[string]string{"traceparent": parent})
	}
	if _, err := client.InsertTx(ctx, tx, check, opts); err != nil {
		if ctx.Err() == context.Canceled && errors.Is(err, context.Canceled) {
			return context.Canceled
		}
		return ErrSchedule
	}
	return nil
}

func Extend(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], check DraftExpiryCheck, deadline time.Time) error {
	err := tx.QueryRow(ctx, `UPDATE app.order_draft
		SET revision = revision + 1, expires_at = $4
		WHERE tenant_id = $1 AND draft_id = $2 AND revision = $3 AND status = 'draft'
			AND expires_at < $4 AND now() < $4
		RETURNING revision, expires_at`, check.TenantID, check.DraftID, check.Revision, deadline).
		Scan(&check.Revision, &deadline)
	if err != nil {
		return ErrChange
	}
	return Schedule(ctx, tx, client, check, deadline)
}

func Cancel(ctx context.Context, tx pgx.Tx, check DraftExpiryCheck) error {
	tag, err := tx.Exec(ctx, `UPDATE app.order_draft
		SET revision = revision + 1, status = 'cancelled'
		WHERE tenant_id = $1 AND draft_id = $2 AND revision = $3 AND status = 'draft'`,
		check.TenantID, check.DraftID, check.Revision)
	if err != nil || tag.RowsAffected() != 1 {
		return ErrChange
	}
	return nil
}
