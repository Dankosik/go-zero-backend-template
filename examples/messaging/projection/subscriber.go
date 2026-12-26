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
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
)

func (s *Store) Run(ctx context.Context, consumer js.Consumer, logical, generation string) error {
	if s == nil || s.pool == nil || s.inserter == nil {
		return inbox.ErrConfig
	}
	if info, _ := jetstream.CheckedPullInfo(consumer); info == nil ||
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
			action, reason := decideRepairError(ctx, err)
			switch action {
			case stopRepair:
				return nil
			case retryRepair:
				slog.ErrorContext(ctx, "projection_repair_retry", slog.String("reason", reason))
			case failRepair:
				return err
			}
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

type repairAction uint8

const (
	failRepair repairAction = iota
	stopRepair
	retryRepair
)

func decideRepairError(ctx context.Context, err error) (repairAction, string) {
	interrupted := ctx.Err()
	if interrupted != nil && errors.Is(err, interrupted) {
		return stopRepair, ""
	}
	if errors.Is(err, inbox.ErrUncertain) {
		if interrupted != nil {
			return stopRepair, ""
		}
		return retryRepair, "uncertain"
	}
	kind, cause := postgres.Classify(context.WithoutCancel(ctx), err)
	switch {
	case kind == postgres.Timeout, kind == postgres.Unavailable && cause == postgres.CauseConnection:
		if interrupted != nil {
			return stopRepair, ""
		}
		return retryRepair, cause
	case kind == postgres.Unavailable:
		switch cause {
		case pgerrcode.InsufficientPrivilege, pgerrcode.UndefinedTable, pgerrcode.UndefinedColumn,
			pgerrcode.InvalidPassword, pgerrcode.InvalidAuthorizationSpecification, pgerrcode.InvalidCatalogName, postgres.CauseTrust:
			return failRepair, ""
		default:
			return retryRepair, cause
		}
	default:
		return failRepair, ""
	}
}
