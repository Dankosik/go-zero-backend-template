package svc

import (
	"context"
	"errors"
	"fmt"

	"example.com/backend/internal/platform/idempotency"
)

var ErrReplayDenied = fmt.Errorf("invitation replay: %w", ErrForbidden)

func AuthorizeReplay(ctx context.Context, db idempotency.RowQuerier, actor Actor, savedID string) error {
	_, member, target, err := invitation(ctx, db, actor, savedID)
	if errors.Is(err, ErrNotFound) {
		return ErrReplayDenied
	}
	if err != nil {
		return err
	}
	if !member.Allows(CreateInvitation) || !member.CanReadInvitation(actor, target) {
		return ErrReplayDenied
	}
	return nil
}
