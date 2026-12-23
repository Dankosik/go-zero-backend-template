package booking

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/booking/internal/handler"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

type Delivery = svc.Delivery

func NewAPI(c local.Config, profile identity.Profile, scope string, trust *identity.Trust, pool *pgxpool.Pool) (*web.Server, error) {
	return NewAPIWithDelivery(c, profile, scope, trust, pool, nil)
}

func NewAPIWithDelivery(c local.Config, profile identity.Profile, scope string, trust *identity.Trust, pool *pgxpool.Pool, delivery *Delivery) (*web.Server, error) {
	if pool == nil {
		return nil, errors.New("booking database pool is required")
	}
	if err := delivery.Validate(); err != nil {
		return nil, err
	}
	if err := svc.ValidateWriteTimeout(c.TimeoutMillis); err != nil {
		return nil, err
	}
	auth, err := identity.Bearer(trust, profile, scope)
	if err != nil {
		return nil, err
	}
	accessSQL, afterReserve := deliveryHooks(delivery)
	server, err := web.NewNoStore("booking-api", c, func(ctx context.Context) bool {
		return auth.Ready(ctx) && svc.CheckReservationAccess(ctx, pool, accessSQL) == nil
	})
	if err != nil {
		return nil, err
	}
	server.Routes.Use(auth.Middleware)
	handler.RegisterHandlers(server.Routes, newServiceContext(pool, c.MaxBytes, afterReserve))
	return server, nil
}

func NewProtectedAPI(ctx context.Context, c local.Server, tls web.TLS, profile identity.Profile, scope string, trust *identity.Trust, pool *pgxpool.Pool) (*web.Server, error) {
	return NewProtectedAPIWithDelivery(ctx, c, tls, profile, scope, trust, pool, nil)
}

func NewProtectedAPIWithDelivery(ctx context.Context, c local.Server, tls web.TLS, profile identity.Profile, scope string, trust *identity.Trust, pool *pgxpool.Pool, delivery *Delivery) (*web.Server, error) {
	if pool == nil {
		return nil, errors.New("booking database pool is required")
	}
	if err := delivery.Validate(); err != nil {
		return nil, err
	}
	if err := web.ValidateHTTPS(c); err != nil {
		return nil, err
	}
	if err := svc.ValidateWriteTimeout(c.TimeoutMillis); err != nil {
		return nil, err
	}
	auth, err := identity.Bearer(trust, profile, scope)
	if err != nil {
		return nil, err
	}
	accessSQL, afterReserve := deliveryHooks(delivery)
	if err := svc.CheckReservationAccess(ctx, pool, accessSQL); err != nil {
		return nil, err
	}
	server, err := web.NewProtected(ctx, "booking-api", c, tls, auth,
		func(ctx context.Context) bool { return svc.CheckReservationAccess(ctx, pool, accessSQL) == nil },
	)
	if err != nil {
		return nil, err
	}
	handler.RegisterHandlers(server.Routes, newServiceContext(pool, c.MaxBytes, afterReserve))
	return server, nil
}

func deliveryHooks(delivery *Delivery) (string, func(context.Context, pgx.Tx, string) error) {
	if delivery == nil {
		return "", nil
	}
	return delivery.AccessSQL, delivery.Enqueue
}

func newServiceContext(pool *pgxpool.Pool, maxBytes int64, afterReserve func(context.Context, pgx.Tx, string) error) *svc.ServiceContext {
	return &svc.ServiceContext{
		Pool:         pool,
		MaxBytes:     maxBytes,
		AfterReserve: afterReserve,
		Customer: func(ctx context.Context) (uuid.UUID, error) {
			caller, ok := identity.Caller(ctx)
			if !ok {
				return uuid.Nil, identity.ErrInvalid
			}
			return svc.CustomerID(ctx, pool, caller.Issuer, caller.Subject)
		},
	}
}
