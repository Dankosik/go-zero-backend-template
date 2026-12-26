package site

import (
	"context"
	"errors"
	"net/http"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/booking/internal/handler"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

func customers(pool *pgxpool.Pool) browser.Accounts {
	return func(ctx context.Context, q browser.AccountQuery) (uuid.UUID, error) {
		if q.Provision {
			_, err := pool.Exec(ctx, `INSERT INTO customers (issuer, subject) VALUES ($1, $2)
				ON CONFLICT (issuer, subject) DO NOTHING`, q.Issuer, q.Subject)
			if err != nil {
				return uuid.Nil(), err
			}
		}
		id, err := svc.CustomerID(ctx, pool, q.Issuer, q.Subject)
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil(), browser.ErrForbidden
		}
		return id, err
	}
}

func New(c local.Config, cfg browser.Config, trust *identity.Trust, pool *pgxpool.Pool) (*web.Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	auth, err := browser.New(cfg, trust, pool, customers(pool))
	if err != nil {
		return nil, err
	}
	service := &svc.ServiceContext{Pool: pool, Customer: func(ctx context.Context) (uuid.UUID, error) {
		id, ok := browser.AccountID(ctx)
		if !ok {
			return uuid.Nil(), identity.ErrInvalid
		}
		return id, nil
	}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/reservations/{id}", handler.GetReservationHandler(service))
	mux.HandleFunc("GET /v1/reservations/count", handler.CountHandler(service))
	return web.New(c.Server(), auth.Handler(mux), web.WithNoStore(), web.WithReady(func(ctx context.Context) bool {
		if !browser.Ready(ctx, pool) {
			return false
		}
		var canRegister bool
		if err := pool.QueryRow(ctx, "SELECT has_table_privilege('customers', 'INSERT')").Scan(&canRegister); err != nil || !canRegister {
			return false
		}
		_, err := pool.Exec(ctx, svc.ReservationProjection)
		return err == nil
	}))
}
