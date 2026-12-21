package worker

import (
	"context"
	"errors"
	"time"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	invitations "example.com/backend/tests/adoption/invitations/testdata/jobs"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
)

func Run(ctx context.Context, pool *pgxpool.Pool) error {
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var ready bool
	err := pool.QueryRow(startup, `SELECT has_table_privilege('app.dispatch_access', 'SELECT')
		AND has_table_privilege('app.invitation_dispatch', 'SELECT')
		AND has_column_privilege('app.invitation_dispatch', 'prepared_at', 'UPDATE')
		AND has_column_privilege('app.invitation_dispatch', 'cancelled_at', 'UPDATE')`).Scan(&ready)
	if err != nil || !ready {
		return jobs.ErrAccess
	}
	r := jobs.NewRegistry()
	jobs.Register(r, "default", 1, &dispatch{pool: pool})
	return jobs.Run(ctx, pool, r)
}

type dispatch struct {
	river.WorkerDefaults[invitations.Dispatch]
	pool *pgxpool.Pool
}

func (w *dispatch) Work(ctx context.Context, job *river.Job[invitations.Dispatch]) error {
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	var revoked, pending bool
	err = tx.QueryRow(ctx, `SELECT a.access_revoked, d.prepared_at IS NULL AND d.cancelled_at IS NULL
		FROM app.dispatch_access a JOIN app.invitation_dispatch d ON a.id=d.invitation_id
		WHERE a.id=$1 FOR UPDATE OF d`, job.Args.InvitationID).Scan(&revoked, &pending)
	if err != nil {
		return err
	}
	if pending {
		_, err = tx.Exec(ctx, `UPDATE app.invitation_dispatch SET
			prepared_at=CASE WHEN NOT $2 AND statement_timestamp()<prepare_by THEN statement_timestamp() END,
			cancelled_at=CASE WHEN $2 OR statement_timestamp()>=prepare_by THEN statement_timestamp() END
			WHERE invitation_id=$1`, job.Args.InvitationID, revoked)
		if err != nil {
			return err
		}
	}
	done, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
	if err != nil {
		return err
	}
	if done.State != rivertype.JobStateCompleted {
		return errors.New("dispatch completion rejected")
	}
	err = postgres.Commit(ctx, tx)
	if errors.Is(err, postgres.ErrCommitAborted) && errors.Is(err, context.Canceled) && ctx.Err() == context.Canceled {
		return context.Canceled
	}
	return err
}
