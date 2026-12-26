package producer

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/jobs/intent"
	"example.com/backend/internal/platform/mailjob"
	"example.com/backend/internal/platform/proc"
)

func Attach(extra *proc.Scope, pool *pgxpool.Pool) (func(context.Context, pgx.Tx, string) error, error) {
	return mailjob.Attach(extra, pool, intent.DeliverySpec)
}
