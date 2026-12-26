// Package jobsmigrate applies and validates River's PostgreSQL schema migrations.
package jobsmigrate

import (
	"cmp"
	"context"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"

	"example.com/backend/internal/platform/postgres/migrate"
)

func migrator(pool *pgxpool.Pool) (*rivermigrate.Migrator[pgx.Tx], error) {
	return rivermigrate.New(riverpgxv5.New(pool), &rivermigrate.Config{
		Line:   "main",
		Schema: "app",
		Logger: slog.New(slog.DiscardHandler),
	})
}

// Apply runs River's schema migrations up and validates the resulting schema in app.
// Pass Apply directly to migrate.Options.River.
func Apply(ctx context.Context, pool *pgxpool.Pool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if pool == nil {
		return migrate.ErrSources
	}
	m, err := migrator(pool)
	if err != nil {
		return err
	}
	if _, err := m.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
		return err
	}
	res, err := m.Validate(ctx, nil)
	if err != nil || !res.OK {
		return cmp.Or(ctx.Err(), migrate.ErrPostconditions)
	}
	return nil
}
