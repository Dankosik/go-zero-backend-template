package projection

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgerrcode"
	js "github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"

	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/postgres"
)

func validConsumer(consumer js.Consumer) bool {
	if consumer == nil {
		return false
	}
	info := consumer.CachedInfo()
	return info != nil && info.Config.MaxDeliver >= 1 &&
		info.Config.MaxRequestMaxBytes > 0 && info.Config.MaxRequestExpires > 0
}

func (s *Store) Run(ctx context.Context, consumer js.Consumer, logical, generation string) error {
	if s == nil || s.pool == nil || s.inserter == nil || !validConsumer(consumer) ||
		!inbox.ValidSubscriptionName(logical) || !inbox.ValidSubscriptionName(generation) {
		return inbox.ErrConfig
	}
	subscriber, err := inbox.NewSubscriber(ctx, s.pool)
	if err != nil {
		return err
	}
	group, runCtx := errgroup.WithContext(ctx)
	group.Go(func() error {
		return s.repairLoop(runCtx, logical)
	})
	group.Go(func() error {
		return subscriber.Run(runCtx, consumer, logical, generation, s.Apply)
	})
	return group.Wait()
}

func (s *Store) repairLoop(ctx context.Context, logical string) error {
	return repairLoopWith(ctx, func(work context.Context) (bool, error) {
		return s.Repair(work, logical)
	})
}

func repairLoopWith(ctx context.Context, repair func(context.Context) (bool, error)) error {
	for ctx.Err() == nil {
		work, cancel := context.WithTimeout(ctx, inbox.HandlerBudget)
		progress, err := repair(work)
		cancel()
		if err != nil {
			if shutdownRepairError(ctx, err) {
				return nil
			}
			reason, ok := retryableRepairError(ctx, err)
			if !ok {
				return err
			}
			slog.ErrorContext(ctx, "projection_repair_retry", slog.String("reason", reason))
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

func shutdownRepairError(ctx context.Context, err error) bool {
	if ctx.Err() == nil {
		return false
	}
	if errors.Is(err, ctx.Err()) || errors.Is(err, inbox.ErrUncertain) {
		return true
	}
	kind, cause := postgres.Classify(context.WithoutCancel(ctx), err)
	return kind == postgres.Timeout || (kind == postgres.Unavailable && cause == "connection")
}

func retryableRepairError(ctx context.Context, err error) (string, bool) {
	if errors.Is(err, inbox.ErrUncertain) {
		return "uncertain", true
	}
	kind, cause := postgres.Classify(context.WithoutCancel(ctx), err)
	switch kind {
	case postgres.Timeout:
		return cause, true
	case postgres.Unavailable:
		switch cause {
		case pgerrcode.InsufficientPrivilege, pgerrcode.UndefinedTable, pgerrcode.UndefinedColumn,
			pgerrcode.InvalidPassword, pgerrcode.InvalidAuthorizationSpecification, pgerrcode.InvalidCatalogName, "trust":
			return "", false
		default:
			return cause, true
		}
	default:
		return "", false
	}
}
