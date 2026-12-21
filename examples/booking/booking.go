package booking

import (
	"context"
	"errors"

	"example.com/backend/examples/booking/internal/handler"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Delivery struct {
	AccessSQL string
	Enqueue   func(context.Context, pgx.Tx, string) error
}

func NewAPI(c local.Config, profile identity.Profile, scope string, trust *identity.Trust, pool *pgxpool.Pool) (*web.Server, error) {
	return NewAPIWithDelivery(c, profile, scope, trust, pool, nil)
}

func NewAPIWithDelivery(c local.Config, profile identity.Profile, scope string, trust *identity.Trust, pool *pgxpool.Pool, delivery *Delivery) (*web.Server, error) {
	if pool == nil {
		return nil, errors.New("booking database pool is required")
	}
	if delivery != nil && (delivery.Enqueue == nil || delivery.AccessSQL == "") {
		return nil, errors.New("booking delivery configuration is incomplete")
	}
	bearer, err := identity.Bearer(trust, profile, scope)
	if err != nil {
		return nil, err
	}
	var accessSQL string
	var afterReserve func(context.Context, pgx.Tx, string) error
	if delivery != nil {
		accessSQL = delivery.AccessSQL
		afterReserve = delivery.Enqueue
	}
	server, err := web.NewNoStore("booking-api", c, func(ctx context.Context) bool {
		if trust.Ready(ctx) != nil {
			return false
		}
		if _, err := pool.Exec(ctx, svc.ReservationProjection+" FOR UPDATE OF m"); err != nil {
			return false
		}
		if accessSQL != "" {
			var ok bool
			if err := pool.QueryRow(ctx, accessSQL).Scan(&ok); err != nil || !ok {
				return false
			}
		}
		return true
	})
	if err != nil {
		return nil, err
	}
	server.Routes.Use(bearer)
	handler.RegisterHandlers(server.Routes, &svc.ServiceContext{Pool: pool, MaxBytes: c.MaxBytes, AfterReserve: afterReserve, Customer: func(ctx context.Context) (uuid.UUID, error) {
		caller, ok := identity.Caller(ctx)
		if !ok {
			return uuid.Nil, identity.ErrInvalid
		}
		return svc.CustomerID(ctx, pool, caller.Issuer, caller.Subject)
	}})
	return server, nil
}
