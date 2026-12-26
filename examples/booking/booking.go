package booking

import (
	"context"
	"net/http"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/booking/internal/handler"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/proc"
)

type Delivery = svc.Delivery

func Mount(delivery *Delivery) bearerapi.Mount[bearerapi.Config] {
	return func(mux *http.ServeMux, pool *pgxpool.Pool, c bearerapi.Config, extra *proc.Scope) (bearerapi.Checks, error) {
		reservations, err := svc.NewReservations(extra, pool, delivery)
		if err != nil {
			return bearerapi.Checks{}, err
		}
		handler.Mount(mux, &svc.ServiceContext{
			Reservations: reservations,
			MaxBytes:     c.MaxBytes,
			Customer: func(ctx context.Context) (uuid.UUID, error) {
				caller, ok := identity.Caller(ctx)
				if !ok {
					return uuid.Nil(), identity.ErrInvalid
				}
				return svc.CustomerID(ctx, pool, caller.Issuer, caller.Subject)
			},
		})
		return bearerapi.Checks{Schema: reservations.CheckSchema, Access: reservations.CheckAccess}, nil
	}
}
