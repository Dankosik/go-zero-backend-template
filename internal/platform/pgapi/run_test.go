package pgapi_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

func TestRunUnwindsPartialStartup(t *testing.T) {
	oteltest.IsolateGlobals(t)
	fix := postgrestest.WriteFixture(t, "app-pass-canary\n")
	opts := pgapi.Options{
		Owner: "orders", ServiceName: "orders-api", StartupTimeout: time.Second,
		Postgres: fix.Config("orders", "orders_app"),
	}
	var pool *pgxpool.Pool
	released := false
	mount := func(ctx context.Context, p *pgxpool.Pool) (*web.Server, func(), error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("startup checks did not receive a deadline")
		}
		pool = p
		return nil, func() {
			if postgrestest.IsClosedPool(t.Context(), p) {
				t.Error("pool closed before trust cleanup")
			}
			released = true
		}, web.ErrTrust
	}
	bad := opts
	bad.Telemetry = &telemetry.Config{Enabled: true}
	if err := pgapi.Run(t.Context(), bad, mount); !errors.Is(err, telemetry.ErrConfig) || pool != nil {
		t.Fatalf("invalid telemetry must fail before mount, got %v", err)
	}
	if err := pgapi.Run(t.Context(), opts, mount); !errors.Is(err, web.ErrTrust) {
		t.Fatalf("expected mount failure, got %v", err)
	}
	if !released || pool == nil || !postgrestest.IsClosedPool(t.Context(), pool) {
		t.Fatal("mount failure left application dependencies open")
	}
}
