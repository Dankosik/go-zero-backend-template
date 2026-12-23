package repair

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
)

const savepointRollbackTimeout = time.Second

var (
	ErrInvalid  = errors.New("job_retry_invalid")
	ErrNotFound = errors.New("job_not_found")
	ErrRunning  = errors.New("job_running")
	ErrMismatch = errors.New("job_retry_mismatch")
)

type Target struct {
	ID      int64
	Kind    string
	Queue   string
	Attempt int
}

func RetryTx(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], target Target) (*rivertype.JobRow, error) {
	if ctx == nil || tx == nil || client == nil ||
		target.ID <= 0 || strings.TrimSpace(target.Kind) == "" || strings.TrimSpace(target.Queue) == "" || target.Attempt < 0 {
		return nil, ErrInvalid
	}
	subTx, err := tx.Begin(ctx)
	if err != nil {
		return nil, err
	}
	retried, err := client.JobRetryTx(ctx, subTx, target.ID)
	if err != nil {
		if rbErr := rollback(ctx, subTx); rbErr != nil {
			_ = rollback(ctx, tx)
			if errors.Is(err, rivertype.ErrNotFound) {
				return nil, fmt.Errorf("rollback retry savepoint: %w", rbErr)
			}
			return nil, err
		}
		if errors.Is(err, rivertype.ErrNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	if checkErr := verify(retried, target); checkErr != nil {
		if rbErr := rollback(ctx, subTx); rbErr != nil {
			_ = rollback(ctx, tx)
			return nil, fmt.Errorf("rollback retry savepoint: %w", rbErr)
		}
		return nil, checkErr
	}
	if err := subTx.Commit(ctx); err != nil {
		_ = rollback(ctx, tx)
		return nil, err
	}
	return retried, nil
}

func verify(job *rivertype.JobRow, target Target) error {
	if job == nil || job.ID != target.ID || job.Kind != target.Kind || job.Queue != target.Queue {
		return ErrMismatch
	}
	if job.State == rivertype.JobStateRunning {
		return ErrRunning
	}
	if job.State != rivertype.JobStateAvailable || job.Attempt != target.Attempt ||
		job.FinalizedAt != nil || job.MaxAttempts <= job.Attempt {
		return ErrMismatch
	}
	return nil
}

func rollback(parent context.Context, tx pgx.Tx) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(parent), savepointRollbackTimeout)
	defer cancel()
	return tx.Rollback(cleanup)
}
