package expiryworker

import (
	"context"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
)

type Worker struct {
	river.WorkerDefaults[expiry.DraftExpiryCheck]
	Pool *pgxpool.Pool
}

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

const (
	errFailure   reasonError = "expiry_failed"
	errReconcile reasonError = "expiry_reconciliation_required"
)

func (w *Worker) ValidateWorker() error {
	if w == nil || w.Pool == nil {
		return jobs.ErrRegistry
	}
	return nil
}

func (w *Worker) CheckPermissions(ctx context.Context) error {
	if w == nil || w.Pool == nil {
		return jobs.ErrAccess
	}
	return jobs.CheckAccess(ctx, w.Pool, `SELECT has_column_privilege('app.order_draft', 'tenant_id', 'SELECT')
		AND has_column_privilege('app.order_draft', 'draft_id', 'SELECT')
		AND has_column_privilege('app.order_draft', 'status', 'SELECT')
		AND has_column_privilege('app.order_draft', 'revision', 'SELECT')
		AND has_column_privilege('app.order_draft', 'expires_at', 'SELECT')
		AND has_column_privilege('app.order_draft', 'status', 'UPDATE')
		AND has_column_privilege('app.order_draft', 'revision', 'UPDATE')
		AND `+enqueue.InsertAccess)
}

func (w *Worker) Work(ctx context.Context, job *river.Job[expiry.DraftExpiryCheck]) error {
	if err := w.ValidateWorker(); err != nil {
		return err
	}
	if job == nil {
		return errFailure
	}
	var metadata struct {
		Traceparent string `json:"traceparent"`
	}
	if err := json.Unmarshal(job.Metadata, &metadata); err != nil {
		metadata.Traceparent = ""
	}
	ctx, span := event.StartAttempt(ctx, event.Attempt{
		Name:   "order.expiry",
		Parent: metadata.Traceparent,
		Retry:  true,
	})
	defer span.End()
	tx, err := w.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return preCommitError(ctx, err, errFailure)
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout='650ms'; SET LOCAL statement_timeout='750ms'`); err != nil {
		return preCommitError(ctx, err, errFailure)
	}
	if err := expire(ctx, tx, job.Args); err != nil {
		return err
	}
	done, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
	if err != nil || done.State != rivertype.JobStateCompleted {
		return preCommitError(ctx, err, errFailure)
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		if errors.Is(err, postgres.ErrCommitAborted) {
			return preCommitError(ctx, err, errFailure)
		}
		confirm, cancel := context.WithTimeout(context.WithoutCancel(ctx), 250*time.Millisecond)
		defer cancel()
		var confirmed bool
		err = w.Pool.QueryRow(confirm, `SELECT EXISTS (
			SELECT FROM app.river_job j, app.order_draft d
			WHERE j.id=$1 AND j.state='completed' AND d.tenant_id=$2 AND d.draft_id=$3 AND d.revision >= $4
		)`, job.ID, job.Args.TenantID, job.Args.DraftID, job.Args.Revision).Scan(&confirmed)
		if err != nil || !confirmed {
			return errReconcile
		}
	}
	return nil
}

func preCommitError(ctx context.Context, err, fallback error) error {
	if ctx.Err() == context.Canceled && errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	return fallback
}

func expire(ctx context.Context, tx pgx.Tx, check expiry.DraftExpiryCheck) error {
	if tx == nil {
		return errFailure
	}
	if check.Revision < 1 {
		return errReconcile
	}
	tag, err := tx.Exec(ctx, `UPDATE app.order_draft SET status='expired', revision=revision+1
		WHERE tenant_id=$1 AND draft_id=$2 AND revision=$3 AND status='draft' AND expires_at <= now()`,
		check.TenantID, check.DraftID, check.Revision)
	if err != nil {
		return preCommitError(ctx, err, errFailure)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	var status string
	var revision int64
	var deadline time.Time
	err = tx.QueryRow(ctx, `SELECT status, revision, expires_at FROM app.order_draft
		WHERE tenant_id=$1 AND draft_id=$2 FOR UPDATE`, check.TenantID, check.DraftID).
		Scan(&status, &revision, &deadline)
	if errors.Is(err, pgx.ErrNoRows) {
		return errReconcile
	}
	if err != nil {
		return preCommitError(ctx, err, errFailure)
	}
	if revision < check.Revision {
		return errReconcile
	}
	switch status {
	case "cancelled", "expired":
		return nil
	case "draft":
		if revision == check.Revision {
			client, err := river.ClientFromContextSafely[pgx.Tx](ctx)
			if err != nil {
				return expiry.ErrSchedule
			}
			return expiry.Schedule(ctx, tx, client, check, deadline)
		}
		check.Revision = revision
		var covered bool
		err = tx.QueryRow(ctx, `SELECT EXISTS (
			SELECT FROM app.river_job WHERE queue='default' AND kind=$1
				AND args @> $2::jsonb AND args=$2::jsonb
				AND state IN ('scheduled','available','running','retryable')
		)`, check.Kind(), check).Scan(&covered)
		if err != nil {
			return preCommitError(ctx, err, errFailure)
		}
		if covered {
			return nil
		}
	}
	return errReconcile
}
