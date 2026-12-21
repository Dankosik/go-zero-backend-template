package main

import (
	"context"
	"errors"
	"time"

	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/postgres"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx"
)

var (
	ErrNotFound    = errors.New("note not found")
	ErrUnavailable = errors.New("notes unavailable")
)

type Notes struct {
	DB      *pgxpool.Pool
	SpaceID int64
}

func (n Notes) Check(ctx context.Context) error {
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
	n.observe(ctx, "ready", start, err)
	return err
}

func operationContext(parent context.Context, maximum time.Duration) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(maximum)
	if limit, ok := parent.Deadline(); ok && limit.Add(-local.CallerReserve).Before(deadline) {
		deadline = limit.Add(-local.CallerReserve)
	}
	return context.WithDeadline(parent, deadline)
}

func (n Notes) acquire(ctx context.Context) (*pgxpool.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	start := time.Now()
	wait, cancelWait := context.WithTimeout(ctx, 50*time.Millisecond)
	conn, err := n.DB.Acquire(wait)
	if err == nil && wait.Err() != nil {
		conn.Release()
		err = wait.Err()
	}
	cancelWait()
	n.observe(ctx, "acquire", start, err)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, ErrUnavailable
	}
	return conn, nil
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
	ctx, cancel := operationContext(parent, 450*time.Millisecond)
	defer cancel()
	conn, err := n.acquire(ctx)
	if err != nil {
		return Note{}, err
	}
	defer conn.Release()
	if err := ctx.Err(); err != nil {
		return Note{}, err
	}

	start := time.Now()
	var note Note
	err = note.scan(conn.QueryRow(ctx, `SELECT `+projection+` FROM app.note
		WHERE space_id = $1 AND id = $2`, n.SpaceID, id))
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	n.observe(ctx, "get", start, err)
	if errors.Is(err, pgx.ErrNoRows) {
		return Note{}, ErrNotFound
	}
	if err != nil {
		return Note{}, err
	}
	return note, nil
}

func (n Notes) observe(ctx context.Context, phase string, start time.Time, err error) {
	stat := n.DB.Stat()
	logx.WithContext(ctx).WithDuration(time.Since(start)).Infow("notes postgres",
		logx.Field("phase", phase), logx.Field("outcome", outcome(err)),
		logx.Field("acquired", stat.AcquiredConns()), logx.Field("idle", stat.IdleConns()),
		logx.Field("constructing", stat.ConstructingConns()), logx.Field("max", stat.MaxConns()),
		logx.Field("canceled_acquires", stat.CanceledAcquireCount()),
		logx.Field("empty_wait_ms", stat.EmptyAcquireWaitTime().Milliseconds()))
}

func outcome(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, pgx.ErrNoRows):
		return "not_found"
	case errors.Is(err, postgres.ErrTarget):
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
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded), pgconn.Timeout(err):
		return "timeout"
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return "connect_error"
	}
	return "failed"
}
