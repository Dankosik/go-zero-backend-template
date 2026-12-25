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

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/examples/booking"
	"example.com/backend/examples/booking/internal/app"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

func validConfig() app.Config {
	c := app.Config{
		ListenOn: "127.0.0.1:8444", MaxBytes: 4096, MaxConcurrent: 8,
		TimeoutMillis: 2000, ShutdownWaitMillis: 5000,
	}
	c.Identity.TrustSource = identity.TrustSource{
		Issuer: "https://127.0.0.1:9443/realms/test",
		CAFile: "/config/issuer.crt",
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
	for name, mutate := range map[string]func(*app.Config){
		"empty_client_id": func(c *app.Config) { c.Identity.ClientID = "" },
		"empty_audience":  func(c *app.Config) { c.Identity.Audience = "" },
		"empty_issuer":    func(c *app.Config) { c.Identity.Issuer = "" },
		"http_issuer":     func(c *app.Config) { c.Identity.Issuer = "http://127.0.0.1:9443/realms/test" },
		"empty_ca":        func(c *app.Config) { c.Identity.CAFile = "" },
		"system_ca":       func(c *app.Config) { c.Identity.CAFile = "system" },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := validConfig()
			mutate(&cfg)
			if err := cfg.Validate(); !errors.Is(err, identity.ErrConfig) {
				t.Fatalf("Validate(%s) = %v, want identity.ErrConfig", name, err)
			}
		})
	}
}

func TestReservationWriteTimeout(t *testing.T) {
	c := validConfig()
	for _, timeout := range []int64{500, 600} {
		c.TimeoutMillis = timeout
		if c.Validate() == nil {
			t.Errorf("Validate accepted TimeoutMillis=%d with no time for a write", timeout)
		}
		if err := app.Run(t.Context(), c, nil); !errors.Is(err, app.ErrConfig) {
			t.Errorf("Run with TimeoutMillis=%d returned %v, want configuration error before opening PostgreSQL", timeout, err)
		}
	}
	c.TimeoutMillis = 601
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate rejected TimeoutMillis=%d: %v", c.TimeoutMillis, err)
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
	if err := os.WriteFile(badYAML, []byte("UnknownKey: 1\n"), 0o600); err != nil {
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
	badID := c
	badID.Identity.Issuer = "http://127.0.0.1:9443/realms/test"
	if err := app.Run(ctx, badID, nil); !errors.Is(err, app.ErrConfig) || !errors.Is(err, identity.ErrConfig) {
		t.Fatalf("invalid identity config was not rejected before opening PostgreSQL: %v", err)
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
		{fmt.Errorf("%w: %w", postgres.ErrTarget, &pgconn.PgError{Code: pgerrcode.InsufficientPrivilege}), "startup", "postgres_target"},
		{identity.ErrConfig, "startup", "identity_config"},
		{identity.ErrUnavailable, "startup", "trust_unavailable"},
		{web.ErrTrust, "startup", "trust_unavailable"},
		{web.ErrListen, "startup", "listen_failed"},
		{web.ErrServe, "serve", "serve_failed"},
		{context.Canceled, "startup", "startup_canceled"},
		{context.DeadlineExceeded, "startup", "startup_timeout"},
		{&pgconn.PgError{Code: pgerrcode.QueryCanceled}, "startup", "postgres_timeout"},
		{&pgconn.PgError{Code: pgerrcode.AdminShutdown}, "startup", "postgres_unavailable"},
		{io.EOF, "startup", "postgres_unavailable"},
		{errors.New("unexpected"), "lifecycle", "unexpected_error"},
	} {
		phase, cause := app.Failure(tc.err)
		if phase != tc.wantPhase || cause != tc.wantCause {
			t.Fatalf("Failure(%v) = (%q, %q), want (%q, %q)", tc.err, phase, cause, tc.wantPhase, tc.wantCause)
		}
	}
}
