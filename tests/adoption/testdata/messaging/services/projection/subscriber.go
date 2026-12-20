package projection

import (
	"context"
	"errors"
	"time"

	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/inbox"
)

func (s *Store) Run(ctx context.Context, consumer js.Consumer, logical, generation string) error {
	ctx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		defer stop()
		done <- s.repairLoop(ctx, logical)
	}()
	err := inbox.Run(ctx, consumer, logical, generation, func(ctx context.Context, d inbox.Delivery) error {
		return inbox.Process(ctx, s.pool, d, s.Apply)
	})
	stop()
	return errors.Join(err, <-done)
}

func (s *Store) repairLoop(ctx context.Context, logical string) error {
	for ctx.Err() == nil {
		work, cancel := context.WithTimeout(ctx, inbox.HandlerBudget)
		progress, err := s.Repair(work, logical)
		cancel()
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, context.Canceled) {
				return nil
			}
			return err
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
