package app_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"example.com/backend/examples/booking"
	"example.com/backend/examples/booking/internal/app"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func validConfig() app.Config {
	c := app.Config{
		Server: local.Server{
			ListenOn: "127.0.0.1:8444", MaxBytes: 4096, MaxConcurrent: 8,
			TimeoutMillis: 2000, ShutdownWaitMillis: 5000,
		},
	}
	c.Identity.Profile = identity.Profile{ClientID: "booking-web", Audience: "booking-api"}
	return c
}

func TestConfigValidation(t *testing.T) {
	c := validConfig()
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.ShutdownWaitMillis = 4000
	if c.Validate() == nil {
		t.Fatal("drain cannot cover HTTPS setup and cleanup")
	}
	c = validConfig()
	c.Identity.ClientID = ""
	if c.Validate() == nil {
		t.Fatal("empty identity client ID must fail validation")
	}
}

func TestLoadConfig(t *testing.T) {
	cfgPath := filepath.Join("..", "..", "cmd", "api", "booking.yaml")
	c, err := app.LoadConfig([]string{"-f", cfgPath})
	if err != nil {
		t.Fatalf("LoadConfig(%s) failed: %v", cfgPath, err)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("checked-in booking.yaml failed Validate(): %v", err)
	}
	if c.Postgres.Database != "booking" || c.Postgres.User != "booking_app" ||
		c.Identity.ClientID != "booking-web" || c.Identity.Audience != "booking-api" {
		t.Fatalf("unexpected booking.yaml values: %+v", c)
	}

	badYAML := filepath.Join(t.TempDir(), "bad.yaml")
	if err := os.WriteFile(badYAML, []byte("UnknownKey: 1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"-f", cfgPath, "extra"},
		{"-unknown"},
		{"-f", filepath.Join(t.TempDir(), "missing.yaml")},
		{"-f", badYAML},
	} {
		if _, err := app.LoadConfig(args); !errors.Is(err, app.ErrConfig) {
			t.Fatalf("LoadConfig(%v) = %v, want ErrConfig", args, err)
		}
	}
}

func TestRunValidatesBeforeOpeningPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	c := validConfig()
	c.ShutdownWaitMillis = 4000
	if err := app.Run(ctx, c, nil); !errors.Is(err, app.ErrConfig) {
		t.Fatalf("expected ErrConfig for short shutdown window, got %v", err)
	}
	c = validConfig()
	for _, delivery := range []*booking.Delivery{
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

func TestFailureClassification(t *testing.T) {
	for _, tc := range []struct {
		err       error
		wantPhase string
		wantCause string
	}{
		{app.ErrConfig, "startup", "configuration_invalid"},
		{telemetry.ErrConfig, "startup", "telemetry_config"},
		{postgres.ErrConfig, "startup", "postgres_config"},
		{postgres.ErrTarget, "startup", "postgres_target"},
		{fmt.Errorf("wrapped: %w", postgres.ErrTarget), "startup", "postgres_target"},
		{fmt.Errorf("%w: %w", postgres.ErrTarget, &pgconn.PgError{Code: "42501"}), "startup", "postgres_target"},
		{web.ErrTrust, "startup", "trust_unavailable"},
		{web.ErrListen, "startup", "listen_failed"},
		{web.ErrServe, "serve", "serve_failed"},
		{context.Canceled, "startup", "startup_canceled"},
		{context.DeadlineExceeded, "startup", "startup_timeout"},
		{&pgconn.PgError{Code: "57014"}, "startup", "postgres_timeout"},
		{&pgconn.PgError{Code: "57P01"}, "startup", "postgres_unavailable"},
		{io.EOF, "startup", "postgres_unavailable"},
		{errors.New("unexpected"), "lifecycle", "unexpected_error"},
	} {
		phase, cause := app.Failure(tc.err)
		if phase != tc.wantPhase || cause != tc.wantCause {
			t.Fatalf("Failure(%v) = (%q, %q), want (%q, %q)", tc.err, phase, cause, tc.wantPhase, tc.wantCause)
		}
	}
}
