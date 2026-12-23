package main

import (
	"context"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/inventory/events/subscriber"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/redrive"
)

func main() {
	redrive.Main("inventory", redrive.Handler{
		Apply: func(ctx context.Context, tx pgx.Tx, d inbox.Delivery) error {
			principal := subscriber.ServicePrincipal(d.LogicalConsumer)
			apply, err := subscriber.NewApply(principal, subscriber.AuthorizePrincipal(principal))
			if err != nil {
				return inbox.ErrInvalid
			}
			return apply(ctx, tx, d)
		},
		Match: func(ctx context.Context, tx pgx.Tx, d inbox.Delivery) (bool, error) {
			principal := subscriber.ServicePrincipal(d.LogicalConsumer)
			match, err := subscriber.NewMatch(principal)
			if err != nil {
				return false, inbox.ErrInvalid
			}
			return match(ctx, tx, d)
		},
	})
}
