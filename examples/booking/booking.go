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

type APIConfig struct {
	Config   local.Config
	Profile  identity.Profile
	Scope    string
	Trust    *identity.Trust
	Pool     *pgxpool.Pool
	Delivery *Delivery
}

type ProtectedAPIConfig struct {
	Server   local.Server
	TLS      web.TLS
	Profile  identity.Profile
	Scope    string
	Trust    *identity.Trust
	Pool     *pgxpool.Pool
	Delivery *Delivery
}

func NewAPI(cfg APIConfig) (*web.Server, error) {
	if cfg.Pool == nil {
		return nil, errors.New("booking database pool is required")
	}
	if err := cfg.Delivery.Validate(); err != nil {
		return nil, err
	}
	if err := svc.ValidateWriteTimeout(cfg.Config.TimeoutMillis); err != nil {
		return nil, err
	}
	auth, err := identity.Bearer(cfg.Trust, cfg.Profile, cfg.Scope)
	if err != nil {
		return nil, err
	}
	accessSQL, afterReserve := deliveryHooks(cfg.Delivery)
	server, err := web.NewNoStore("booking-api", cfg.Config, func(ctx context.Context) bool {
		return auth.Ready(ctx) && svc.CheckReservationAccess(ctx, cfg.Pool, accessSQL) == nil
	})
	if err != nil {
		return nil, err
	}
	server.Routes.Use(auth.Middleware)
	handler.RegisterHandlers(server.Routes, newServiceContext(cfg.Pool, cfg.Config.MaxBytes, afterReserve))
	return server, nil
}

func NewProtectedAPI(ctx context.Context, cfg ProtectedAPIConfig) (*web.Server, error) {
	if cfg.Pool == nil {
		return nil, errors.New("booking database pool is required")
	}
	if err := cfg.Delivery.Validate(); err != nil {
		return nil, err
	}
	if err := web.ValidateHTTPS(cfg.Server); err != nil {
		return nil, err
	}
	if err := svc.ValidateWriteTimeout(cfg.Server.TimeoutMillis); err != nil {
		return nil, err
	}
	auth, err := identity.Bearer(cfg.Trust, cfg.Profile, cfg.Scope)
	if err != nil {
		return nil, err
	}
	accessSQL, afterReserve := deliveryHooks(cfg.Delivery)
	if err := svc.CheckReservationAccess(ctx, cfg.Pool, accessSQL); err != nil {
		return nil, err
	}
	server, err := web.NewProtected(ctx, "booking-api", cfg.Server, cfg.TLS, auth,
		func(ctx context.Context) bool { return svc.CheckReservationAccess(ctx, cfg.Pool, accessSQL) == nil },
	)
	if err != nil {
		return nil, err
	}
	handler.RegisterHandlers(server.Routes, newServiceContext(cfg.Pool, cfg.Server.MaxBytes, afterReserve))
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
