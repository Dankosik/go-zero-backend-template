package producer

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/notice"
	"example.com/backend/examples/invitations/jobs/intent"
	"example.com/backend/internal/platform/mailjob"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
)

func Attach(extra *proc.Scope, pool *pgxpool.Pool) (func(context.Context, pgx.Tx, notice.Mail) error, error) {
	if err := extra.Require(func(ctx context.Context) error {
		observer := postgres.Observer{Pool: pool, Message: "invitation resend"}
		return observer.CheckPredicate(ctx, "delivery", `SELECT has_table_privilege('app.invitation_resend_source', 'SELECT')
			AND has_table_privilege('app.invitation_resends', 'SELECT')
			AND has_table_privilege('app.invitation_resends', 'INSERT')
			AND has_column_privilege('app.invitation_resends', 'requested_at', 'UPDATE')`)
	}); err != nil {
		return nil, err
	}
	return mailjob.Attach(extra, pool, intent.DeliverySpec)
}
