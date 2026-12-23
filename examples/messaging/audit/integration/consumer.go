//go:build integration

package rehearsal

import (
	"context"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/messaging/audit/internal/consumer"
	"example.com/backend/internal/platform/inbox/consume"
)

func Apply(ctx context.Context, tx pgx.Tx, d inbox.Delivery) error {
	return consumer.Apply(ctx, tx, d)
}

func Match(ctx context.Context, tx pgx.Tx, d inbox.Delivery) (bool, error) {
	return consumer.Match(ctx, tx, d)
}
