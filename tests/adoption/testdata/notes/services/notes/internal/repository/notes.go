package repository

import (
	"context"
	"errors"
	"time"

	"example.org/library/internal/platform/local"
	"example.org/library/internal/platform/postgres"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx"
)

var ErrNotFound = errors.New("note not found")

type Notes struct {
	DB      *pgxpool.Pool
	SpaceID int64
}

type Note struct {
	Title    string
	Revision int64
}

func (n Notes) Check(ctx context.Context) error {
	start := time.Now()
	var ready bool
	err := n.DB.QueryRow(ctx, `SELECT NOT pg_is_in_recovery()
		AND NOT current_setting('transaction_read_only')::boolean
		AND NOT EXISTS (SELECT space_id, id, title, revision FROM app.note WHERE false)`).Scan(&ready)
	if err == nil && !ready {
		err = postgres.ErrTarget
	}
	if err == nil {
		err = ctx.Err()
	}
	n.observe(ctx, "ready", start, err)
	return err
}

func (n Notes) Get(parent context.Context, id int64) (Note, error) {
	deadline := time.Now().Add(450 * time.Millisecond)
	if limit, ok := parent.Deadline(); ok && limit.Add(-local.CallerReserve).Before(deadline) {
		deadline = limit.Add(-local.CallerReserve)
	}
	ctx, cancel := context.WithDeadline(parent, deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return Note{}, err
	}

	start := time.Now()
	wait, cancelWait := context.WithTimeout(ctx, 50*time.Millisecond)
	conn, err := n.DB.Acquire(wait)
	if err == nil {
		defer conn.Release()
		err = wait.Err()
	}
	cancelWait()
	n.observe(ctx, "acquire", start, err)
	if err != nil {
		return Note{}, err
	}
	if err := ctx.Err(); err != nil {
		return Note{}, err
	}

	start = time.Now()
	var note Note
	err = conn.QueryRow(ctx, `SELECT title, revision FROM app.note
		WHERE space_id = $1 AND id = $2`, n.SpaceID, id).Scan(&note.Title, &note.Revision)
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
