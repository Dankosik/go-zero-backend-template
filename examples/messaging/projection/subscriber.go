package projection

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/zeromicro/go-zero/core/logx"
	"golang.org/x/sync/errgroup"

	"example.com/backend/internal/platform/inbox/consume"
)

func (s *Store) Run(ctx context.Context, consumer js.Consumer, logical, generation string) error {
	subscriber, err := inbox.NewSubscriber(ctx, s.pool)
	if err != nil {
		return err
	}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	var group errgroup.Group
	group.Go(func() error {
		defer stop()
		return s.repairLoop(runCtx, logical)
	})
	group.Go(func() error {
		defer stop()
		return subscriber.Run(runCtx, consumer, logical, generation, s.Apply)
	})
	return group.Wait()
}

func (s *Store) repairLoop(ctx context.Context, logical string) error {
	for ctx.Err() == nil {
		work, cancel := context.WithTimeout(ctx, inbox.HandlerBudget)
		progress, err := s.Repair(work, logical)
		cancel()
		if err != nil {
			if ctx.Err() != nil && (errors.Is(err, ctx.Err()) || errors.Is(err, inbox.ErrUncertain)) {
				return nil
			}
			if !retryRepair(err) {
				return err
			}
			logx.WithContext(ctx).Error("projection_repair_retry")
		}
		if !progress {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Second):
			}
		}
	}
	return nil
}

func retryRepair(err error) bool {
	if errors.Is(err, inbox.ErrUncertain) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, pgconn.ErrConnClosed) {
		return true
	}
	if pg, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch pg.Code {
		case pgerrcode.SerializationFailure, pgerrcode.DeadlockDetected, pgerrcode.LockNotAvailable, pgerrcode.QueryCanceled, pgerrcode.TooManyConnections:
			return true
		}
	}
	return false
}
