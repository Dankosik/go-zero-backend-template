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
	"github.com/zeromicro/go-zero/rest"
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

func New(c local.Config, cfg browser.Config, trust *identity.Trust, pool *pgxpool.Pool) (*rest.Server, error) {
	auth, err := browser.New(cfg, trust, pool, customers(pool))
	if err != nil {
		return nil, err
	}
	server, err := web.New("booking", c, func(ctx context.Context) bool {
		return readySite(ctx, pool)
	})
	if err != nil {
		return nil, err
	}
	auth.Register(server)
	handler.RegisterHandlers(server, &svc.ServiceContext{Pool: pool, Customer: func(ctx context.Context) (uuid.UUID, error) {
		id, ok := browser.AccountID(ctx)
		if !ok {
			return uuid.Nil, identity.ErrInvalid
		}
		return id, nil
	}})
	return server, nil
}

func NewAPI(c local.Config, profile identity.Profile, scope string, trust *identity.Trust, pool *pgxpool.Pool) (*rest.Server, error) {
	if pool == nil {
		return nil, errors.New("booking database pool is required")
	}
	bearer, err := identity.Bearer(trust, profile, scope)
	if err != nil {
		return nil, err
	}
	server, err := web.New("booking-api", c, func(ctx context.Context) bool {
		return readyAPI(ctx, trust, pool)
	})
	if err != nil {
		return nil, err
	}
	server.Use(bearer)
	resolve := customers(pool)
	handler.RegisterHandlers(server, &svc.ServiceContext{Pool: pool, Customer: func(ctx context.Context) (uuid.UUID, error) {
		caller, ok := identity.Caller(ctx)
		if !ok {
			return uuid.Nil, identity.ErrInvalid
		}
		return resolve(ctx, caller.Issuer, caller.Subject, false)
	}})
	return server, nil
}

func readySite(ctx context.Context, pool *pgxpool.Pool) bool {
	var ok bool
	err := pool.QueryRow(ctx, `SELECT NOT pg_is_in_recovery()
		AND NOT current_setting('transaction_read_only')::boolean
		AND has_table_privilege('identity_sessions', 'SELECT, INSERT, UPDATE, DELETE')
		AND has_table_privilege('identity_attempts', 'SELECT, INSERT, UPDATE, DELETE')
		AND has_table_privilege('customers', 'SELECT, INSERT')
		AND has_table_privilege('reservations', 'SELECT')
		AND NOT EXISTS (SELECT cookie_hash, account_id, issuer, client_id, subject, sid, key_id, sealed, idle_until, absolute_until, version, refreshing_until FROM identity_sessions WHERE false)
		AND NOT EXISTS (SELECT state_hash, binding_hash, issuer, client_id, origin, signing_out, previous, verifier, nonce, claimed, expires_at FROM identity_attempts WHERE false)
		AND NOT EXISTS (SELECT account_id, issuer, subject FROM customers WHERE false)
		AND NOT EXISTS (SELECT customer_id FROM reservations WHERE false)`).Scan(&ok)
	return err == nil && ok
}

func readyAPI(ctx context.Context, trust *identity.Trust, pool *pgxpool.Pool) bool {
	if trust.Ready(ctx) != nil {
		return false
	}
	var ok bool
	err := pool.QueryRow(ctx, `SELECT has_table_privilege('customers', 'SELECT')
		AND has_table_privilege('reservations', 'SELECT')
		AND NOT EXISTS (SELECT account_id, issuer, subject FROM customers WHERE false)
		AND NOT EXISTS (SELECT customer_id FROM reservations WHERE false)`).Scan(&ok)
	return err == nil && ok
}
