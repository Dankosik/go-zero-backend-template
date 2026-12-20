package repository

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

var (
	ErrConflict       = errors.New("note edit conflict")
	ErrInvariant      = errors.New("unexpected note revision")
	ErrUnavailable    = errors.New("notes unavailable")
	ErrAborted        = errors.New("note edit aborted")
	ErrOutcomeUnknown = errors.New("note edit outcome unknown")
)

type Edit struct {
	Actor, ID, Expected int64
	Op                  [16]byte
	Title               string
}

type EditResult struct {
	Revision int64
	Changed  bool
}

func (n Notes) Rename(parent context.Context, edit Edit) (EditResult, error) {
	op, cancel := operationContext(parent, 1350*time.Millisecond)
	defer cancel()
	end, _ := op.Deadline()
	work, stop := context.WithDeadline(op, end.Add(-550*time.Millisecond))
	defer stop()
	conn, err := n.acquire(work)
	if err != nil {
		return EditResult{}, err
	}
	defer conn.Release()

	start := time.Now()
	tx, err := conn.BeginTx(work, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		err = commandFailure(work, err)
		n.observe(work, "begin", start, err)
		return EditResult{}, err
	}
	defer n.rollback(parent, tx)
	n.observe(work, "begin", start, nil)

	start = time.Now()
	result, err := save(work, tx, n.SpaceID, edit)
	n.observe(work, "write", start, err)
	if err != nil {
		return EditResult{}, err
	}
	if !result.Changed {
		return result, nil
	}
	if err := work.Err(); err != nil {
		return EditResult{}, err
	}

	start = time.Now()
	err = commitFailure(tx.Commit(op))
	n.observe(op, "commit", start, err)
	if err != nil {
		return EditResult{}, err
	}
	return result, nil
}

func (n Notes) rollback(parent context.Context, tx pgx.Tx) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(parent), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := tx.Rollback(cleanup); !errors.Is(err, pgx.ErrTxClosed) {
		n.observe(cleanup, "rollback", start, err)
	}
}

func save(ctx context.Context, tx pgx.Tx, spaceID int64, edit Edit) (EditResult, error) {
	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout='650ms'; SET LOCAL statement_timeout='750ms'`); err != nil {
		return EditResult{}, commandFailure(ctx, err)
	}
	op := pgtype.UUID{Bytes: edit.Op, Valid: true}
	tag, err := tx.Exec(ctx, `INSERT INTO app.edit (space_id, actor, op, note_id, expected, title)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (space_id, actor, op) DO NOTHING`,
		spaceID, edit.Actor, op, edit.ID, edit.Expected, edit.Title)
	if err != nil {
		return EditResult{}, commandFailure(ctx, err)
	}
	if tag.RowsAffected() == 0 {
		var id, expected int64
		var title string
		err := tx.QueryRow(ctx, `SELECT note_id, expected, title FROM app.edit
			WHERE space_id = $1 AND actor = $2 AND op = $3`, spaceID, edit.Actor, op).Scan(&id, &expected, &title)
		if errors.Is(err, pgx.ErrNoRows) {
			return EditResult{}, ErrOutcomeUnknown
		}
		if err != nil {
			return EditResult{}, commandFailure(ctx, err)
		}
		if id != edit.ID || expected != edit.Expected || title != edit.Title {
			return EditResult{}, ErrConflict
		}
		return EditResult{Revision: expected + 1}, nil
	}

	var revision int64
	err = tx.QueryRow(ctx, `UPDATE app.note SET title = $3, revision = revision + 1
		WHERE space_id = $1 AND id = $2 AND revision = $4
		RETURNING revision`, spaceID, edit.ID, edit.Title, edit.Expected).Scan(&revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return EditResult{}, ErrConflict
	}
	if err != nil {
		return EditResult{}, commandFailure(ctx, err)
	}
	if revision != edit.Expected+1 {
		return EditResult{}, ErrInvariant
	}
	return EditResult{Revision: revision, Changed: true}, nil
}

func commandFailure(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if p, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch p.Code {
		case "40001", "40P01", "55P03", "57014", "53300":
			return ErrUnavailable
		}
	}
	if errors.Is(err, pgconn.ErrConnClosed) {
		return ErrUnavailable
	}
	return err
}

func commitFailure(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrTxCommitRollback) || pgconn.SafeToRetry(err) {
		if errors.Is(err, context.DeadlineExceeded) {
			return context.DeadlineExceeded
		}
		return ErrAborted
	}
	if p, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch p.Code {
		case "40001", "40P01":
			return ErrUnavailable
		case "23514":
			if p.SeverityUnlocalized == "ERROR" && p.SchemaName == "app" && p.TableName == "note" && p.ConstraintName == "note_confirmed" {
				return ErrAborted
			}
		case "40003", "08007":
			return ErrOutcomeUnknown
		}
	}
	return ErrOutcomeUnknown
}
