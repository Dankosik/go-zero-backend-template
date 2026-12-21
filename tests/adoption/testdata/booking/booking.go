package booking

import (
	"context"
	"errors"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/adoption/testdata/booking/internal/handler"
	"example.com/backend/tests/adoption/testdata/booking/internal/svc"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func customers(pool *pgxpool.Pool) browser.Accounts {
	return func(ctx context.Context, issuer, subject string, login bool) (uuid.UUID, error) {
		if login {
			_, err := pool.Exec(ctx, `INSERT INTO customers (issuer, subject) VALUES ($1, $2)
				ON CONFLICT (issuer, subject) DO NOTHING`, issuer, subject)
			if err != nil {
				return uuid.Nil, err
			}
		}
		var id uuid.UUID
		err := pool.QueryRow(ctx, "SELECT account_id FROM customers WHERE issuer = $1 AND subject = $2", issuer, subject).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, browser.ErrForbidden
		}
		return id, err
	}
}

func New(c local.Config, cfg browser.Config, trust *identity.Trust, pool *pgxpool.Pool) (*web.Server, error) {
	auth, err := browser.New(cfg, trust, pool, customers(pool))
	if err != nil {
		return nil, err
	}
	server, err := web.NewNoStore("booking", c, func(ctx context.Context) bool {
		if !browser.Ready(ctx, pool) {
			return false
		}
		var canRegister bool
		if err := pool.QueryRow(ctx, "SELECT has_table_privilege('customers', 'INSERT')").Scan(&canRegister); err != nil || !canRegister {
			return false
		}
		_, err := pool.Exec(ctx, reservationProjection)
		return err == nil
	})
	if err != nil {
		return nil, err
	}
	auth.Register(server.Routes)
	handler.RegisterHandlers(server.Routes, &svc.ServiceContext{Pool: pool, Customer: func(ctx context.Context) (uuid.UUID, error) {
		id, ok := browser.AccountID(ctx)
		if !ok {
			return uuid.Nil, identity.ErrInvalid
		}
		return id, nil
	}})
	return server, nil
}

func NewAPI(c local.Config, profile identity.Profile, scope string, trust *identity.Trust, pool *pgxpool.Pool) (*web.Server, error) {
	if pool == nil {
		return nil, errors.New("booking database pool is required")
	}
	bearer, err := identity.Bearer(trust, profile, scope)
	if err != nil {
		return nil, err
	}
	server, err := web.NewNoStore("booking-api", c, func(ctx context.Context) bool {
		if trust.Ready(ctx) != nil {
			return false
		}
		_, err := pool.Exec(ctx, reservationProjection+" FOR UPDATE OF m")
		return err == nil
	})
	if err != nil {
		return nil, err
	}
	server.Routes.Use(bearer)
	resolve := customers(pool)
	handler.RegisterHandlers(server.Routes, &svc.ServiceContext{Pool: pool, MaxBytes: c.MaxBytes, Customer: func(ctx context.Context) (uuid.UUID, error) {
		caller, ok := identity.Caller(ctx)
		if !ok {
			return uuid.Nil, identity.ErrInvalid
		}
		return resolve(ctx, caller.Issuer, caller.Subject, false)
	}})
	return server, nil
}

const reservationProjection = `SELECT c.account_id, c.issuer, c.subject,
	m.customer_id, m.office, m.rooms, m.manages,
	r.reservation_id, r.customer_id, r.office, r.room, r.request_key
	FROM customers c CROSS JOIN office_staff m CROSS JOIN reservations r LIMIT 0`
