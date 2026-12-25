package notes

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
)

const (
	acquireTimeout = 50 * time.Millisecond
	readBudget     = 450 * time.Millisecond
)

var (
	ErrNotFound    = errors.New("note not found")
	ErrUnavailable = errors.New("notes unavailable")
)

type Notes struct {
	DB      *pgxpool.Pool
	SpaceID int64
}

func (n Notes) db() postgres.Observer {
	return postgres.Observer{
		Pool:      n.DB,
		Message:   "notes postgres",
		MapError:  mapNoteError,
		MapCommit: mapNoteCommit,
	}
}

func (n Notes) Check(ctx context.Context) error {
	if n.DB == nil {
		return postgres.ErrTarget
	}
	start := time.Now()
	var ready bool
	err := n.DB.QueryRow(ctx, `SELECT NOT pg_is_in_recovery()
		AND NOT current_setting('transaction_read_only')::boolean
		AND has_column_privilege('app.note', 'title', 'UPDATE')
		AND has_column_privilege('app.note', 'revision', 'UPDATE')
		AND has_table_privilege('app.edit', 'INSERT')
		AND has_table_privilege('app.edit', 'SELECT')
		AND NOT EXISTS (SELECT space_id, actor, op, note_id, expected, title FROM app.edit WHERE false)
		AND NOT EXISTS (SELECT space_id, id, `+projection+` FROM app.note WHERE false)
		AND `+projectionTypes).Scan(&ready)
	if err == nil && !ready {
		err = postgres.ErrTarget
	}
	if err == nil {
		err = ctx.Err()
	}
	_ = n.db().Observe(ctx, "ready", start, err)
	return err
}

func (n Notes) Get(parent context.Context, id int64) (Note, error) {
	if n.DB == nil {
		if err := parent.Err(); err != nil {
			return Note{}, err
		}
		if id != 1 {
			return Note{}, ErrNotFound
		}
		return Note{Title: "local", Revision: 1}, nil
	}
	ctx, cancel := correlation.OperationContext(parent, readBudget)
	defer cancel()
	db := n.db()
	conn, err := db.Acquire(ctx, acquireTimeout, 0)
	if err != nil {
		return Note{}, err
	}
	defer conn.Release()
	start := time.Now()
	if err := ctx.Err(); err != nil {
		conn.Release()
		_ = db.Observe(ctx, "before_get", start, err)
		return Note{}, err
	}

	var note Note
	err = note.scan(conn.QueryRow(ctx, `SELECT `+projection+` FROM app.note
		WHERE space_id = $1 AND id = $2`, n.SpaceID, id))
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	conn.Release()
	err = db.Observe(ctx, "get", start, err)
	if errors.Is(err, pgx.ErrNoRows) {
		return Note{}, ErrNotFound
	}
	if err != nil {
		return Note{}, err
	}
	return note, nil
}

func mapNoteError(ctx context.Context, err error) postgres.Result {
	mapped := commandFailure(ctx, err)
	kind, cause := postgres.Classify(context.WithoutCancel(ctx), mapped)
	return postgres.Result{Outcome: outcome(mapped, kind), Cause: cause, Err: mapped}
}

func mapNoteCommit(err error) postgres.Result {
	mapped := commitFailure(err)
	kind, cause := postgres.Classify(context.Background(), mapped)
	return postgres.Result{Outcome: outcome(mapped, kind), Cause: cause, Err: mapped}
}

func outcome(err error, kind postgres.Kind) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, pgx.ErrNoRows):
		return "not_found"
	case kind == postgres.Target:
		return "target_rejected"
	case errors.Is(err, ErrConflict):
		return "conflict"
	case errors.Is(err, ErrUnavailable):
		return "unavailable"
	case errors.Is(err, ErrOutcomeUnknown):
		return "outcome_unknown"
	case errors.Is(err, ErrAborted):
		return "aborted"
	case errors.Is(err, ErrInvariant):
		return "invariant"
	case kind == postgres.Canceled:
		return "canceled"
	case kind == postgres.Timeout:
		return "timeout"
	case kind == postgres.Unavailable:
		return "unavailable"
	}
	return "failed"
}
