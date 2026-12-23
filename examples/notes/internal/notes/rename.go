package notes

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

const (
	renameBudget        = 1350 * time.Millisecond
	renameCommitReserve = 550 * time.Millisecond
)

var (
	ErrConflict       = errors.New("note edit conflict")
	ErrInvariant      = errors.New("unexpected note revision")
	ErrAborted        = errors.New("note edit aborted")
	ErrTimeout        = errors.New("note edit timed out")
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
	op, cancel := local.OperationContext(parent, renameBudget)
	defer cancel()
	work, stop := postgres.WorkContext(op, renameCommitReserve)
	defer stop()
	db := n.db()
	conn, err := db.Acquire(work, acquireTimeout, 0)
	if err != nil {
		return EditResult{}, err
	}
	defer conn.Release()
	return postgres.Write(op, conn, renameCommitReserve, db.Report, func(ctx context.Context, tx pgx.Tx) (EditResult, bool, error) {
		result, err := save(ctx, tx, n.SpaceID, edit)
		return result, result.Changed, err
	})
}

func save(ctx context.Context, tx pgx.Tx, spaceID int64, edit Edit) (EditResult, error) {
	op := pgtype.UUID{Bytes: edit.Op, Valid: true}
	tag, err := tx.Exec(ctx, `INSERT INTO app.edit (space_id, actor, op, note_id, expected, title)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (space_id, actor, op) DO NOTHING`,
		spaceID, edit.Actor, op, edit.ID, edit.Expected, edit.Title)
	if err != nil {
		return EditResult{}, err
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
			return EditResult{}, err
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
		return EditResult{}, err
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
	switch kind, _ := postgres.Classify(ctx, err); kind {
	case postgres.Unavailable:
		return errors.Join(ErrUnavailable, err)
	case postgres.Timeout:
		return errors.Join(ErrTimeout, err)
	default:
		return err
	}
}

func commitFailure(err error) error {
	if err == nil {
		return nil
	}
	p, serverError := errors.AsType[*pgconn.PgError](err)
	if errors.Is(err, postgres.ErrCommitAborted) {
		if serverError {
			return errors.Join(ErrUnavailable, err)
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return errors.Join(ErrAborted, err)
	}
	if serverError && p.Code == pgerrcode.CheckViolation && p.SeverityUnlocalized == "ERROR" &&
		p.SchemaName == "app" && p.TableName == "note" && p.ConstraintName == "note_confirmed" {
		return ErrAborted
	}
	return errors.Join(ErrOutcomeUnknown, err)
}
