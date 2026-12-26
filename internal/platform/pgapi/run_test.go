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
	released := 0
	mount := func(ctx context.Context, p *pgxpool.Pool) (*web.Server, func(), error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("startup checks did not receive a deadline")
		}
		pool = p
		return nil, func() {
			if postgrestest.IsClosedPool(t.Context(), p) {
				t.Error("pool closed before trust cleanup")
			}
			released++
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
	if released != 1 || pool == nil || !postgrestest.IsClosedPool(t.Context(), pool) {
		t.Fatal("mount failure left application dependencies open")
	}
}

func TestCleanupSharesOneDeadline(t *testing.T) {
	oteltest.IsolateGlobals(t)
	fix := postgrestest.WriteFixture(t, "app-pass-canary\n")
	opts := pgapi.Options{
		Owner: "orders", ServiceName: "orders-api", StartupTimeout: time.Second,
		Postgres: fix.Config("orders", "orders_app"),
	}
	release := make(chan struct{})
	defer close(release)
	done := make(chan error, 1)
	go func() {
		done <- pgapi.Run(t.Context(), opts, func(_ context.Context, pool *pgxpool.Pool) (*web.Server, func(), error) {
			t.Cleanup(pool.Close)
			return nil, func() { <-release }, web.ErrTrust
		})
	}()
	select {
	case err := <-done:
		if !errors.Is(err, pgapi.ErrCleanupTimeout) || !errors.Is(err, web.ErrTrust) {
			t.Fatalf("expected cleanup timeout with original startup error, got %v", err)
		}
	case <-time.After(2 * web.CleanupTimeout):
		t.Fatal("cleanup waited beyond shutdown budget")
	}
}
