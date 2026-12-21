package app_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"

	"github.com/jackc/pgx/v5"
)

func TestServerRequiresEnoughTimeToWrite(t *testing.T) {
	c := app.Config{Server: local.Server{ListenOn: "127.0.0.1:8443", MaxBytes: 4096, MaxConcurrent: 8, TimeoutMillis: 600, ShutdownWaitMillis: 5000}}
	if c.Validate() == nil {
		t.Fatal("configuration cannot leave time for a write")
	}
	c.TimeoutMillis = 2000
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.ShutdownWaitMillis = 4000
	if c.Validate() == nil {
		t.Fatal("drain cannot cover HTTPS setup and cleanup")
	}
}

func TestRunValidatesBeforeOpeningPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	c := app.Config{Server: local.Server{ListenOn: "127.0.0.1:8443", MaxBytes: 4096, MaxConcurrent: 8, TimeoutMillis: 600, ShutdownWaitMillis: 5000}}
	if err := app.Run(ctx, c, nil); !errors.Is(err, app.ErrConfig) {
		t.Fatalf("600 ms leaves no time for a write, got %v", err)
	}
	c.TimeoutMillis = 601
	for _, delivery := range []*app.Delivery{
		{AccessSQL: "SELECT true"},
		{Enqueue: func(context.Context, pgx.Tx, string) error { return nil }},
	} {
		if err := app.Run(ctx, c, delivery); !errors.Is(err, app.ErrConfig) {
			t.Fatal("incomplete delivery must stop startup before opening PostgreSQL")
		}
	}
	if err := app.Run(ctx, c, nil); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("expected PostgreSQL configuration check after validating server settings, got %v", err)
	}
	c.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "https://collector.test:4318"}
	if err := app.Run(ctx, c, nil); !errors.Is(err, app.ErrConfig) {
		t.Fatalf("invalid telemetry config was not rejected before opening PostgreSQL: %v", err)
	}
}
