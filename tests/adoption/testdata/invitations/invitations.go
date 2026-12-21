package invitations

import (
	"context"
	"errors"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/adoption/testdata/invitations/internal/handler"
	"example.com/backend/tests/adoption/testdata/invitations/internal/svc"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/rest"
)

func New(c local.Config, cfg browser.Config, trust *identity.Trust, pool *pgxpool.Pool) (*rest.Server, error) {
	auth, err := browser.New(cfg, trust, pool, employees(pool))
	if err != nil {
		return nil, err
	}
	server, err := web.New("invitations", c, func(ctx context.Context) bool {
		return ready(ctx, pool)
	})
	if err != nil {
		return nil, err
	}
	auth.Register(server)
	handler.RegisterHandlers(server, &svc.ServiceContext{Pool: pool, MaxBytes: c.MaxBytes})
	return server, nil
}

const readyQuery = `SELECT NOT pg_is_in_recovery()
	AND NOT current_setting('transaction_read_only')::boolean
	AND has_table_privilege('identity_sessions', 'SELECT, INSERT, UPDATE, DELETE')
	AND has_table_privilege('identity_attempts', 'SELECT, INSERT, UPDATE, DELETE')
	AND has_table_privilege('employees', 'SELECT')
	AND has_table_privilege('confirmations', 'INSERT')
	AND has_column_privilege('confirmations', 'account_id', 'INSERT')
	AND has_column_privilege('confirmations', 'value', 'INSERT')
	AND NOT EXISTS (SELECT cookie_hash, account_id, issuer, client_id, subject, sid, key_id, sealed, idle_until, absolute_until, version, refreshing_until FROM identity_sessions WHERE false)
	AND NOT EXISTS (SELECT state_hash, binding_hash, issuer, client_id, origin, signing_out, previous, verifier, nonce, claimed, expires_at FROM identity_attempts WHERE false)
	AND NOT EXISTS (SELECT account_id, issuer, subject FROM employees WHERE false)`

func ready(ctx context.Context, pool *pgxpool.Pool) bool {
	var ok bool
	err := pool.QueryRow(ctx, readyQuery).Scan(&ok)
	return err == nil && ok
}

func employees(pool *pgxpool.Pool) browser.Accounts {
	return func(ctx context.Context, issuer, subject string, _ bool) (uuid.UUID, error) {
		var id uuid.UUID
		err := pool.QueryRow(ctx, "SELECT account_id FROM employees WHERE issuer = $1 AND subject = $2", issuer, subject).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, browser.ErrForbidden
		}
		return id, err
	}
}
