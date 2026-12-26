package producer

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/notice"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/jobs/intent"
	"example.com/backend/internal/platform/mailjob"
	"example.com/backend/internal/platform/proc"
)

func Attach(extra *proc.Scope, pool *pgxpool.Pool) (func(context.Context, pgx.Tx, notice.Mail) error, error) {
	if err := extra.Require(func(ctx context.Context) error {
		return svc.CheckResendAccess(ctx, pool)
	}); err != nil {
		return nil, err
	}
	return mailjob.Attach(extra, pool, intent.DeliverySpec)
}
