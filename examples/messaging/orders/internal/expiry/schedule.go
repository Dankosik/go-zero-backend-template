package expiry

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
)

type DraftExpiryCheck struct {
	TenantID string `json:"tenant_id"`
	DraftID  string `json:"draft_id"`
	Revision int64  `json:"revision"`
}

func (DraftExpiryCheck) Kind() string { return "order_draft_expiry_v1" }

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

const (
	ErrSchedule reasonError = "expiry_schedule_failed"
	ErrChange   reasonError = "draft_change_failed"
)

func validCheck(check DraftExpiryCheck, deadline time.Time) bool {
	return check.TenantID != "" && check.DraftID != "" && check.Revision >= 1 && !deadline.IsZero()
}

func Schedule(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], check DraftExpiryCheck, deadline time.Time) error {
	if tx == nil || client == nil || !validCheck(check, deadline) {
		return ErrSchedule
	}
	opts := &river.InsertOpts{ScheduledAt: deadline}
	if _, err := client.InsertTx(ctx, tx, check, opts); err != nil {
		if ctx.Err() == context.Canceled && errors.Is(err, context.Canceled) {
			return context.Canceled
		}
		return ErrSchedule
	}
	return nil
}

func Extend(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], check DraftExpiryCheck, deadline time.Time) error {
	if tx == nil || client == nil || !validCheck(check, deadline) {
		return ErrChange
	}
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
