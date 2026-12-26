package app_test

import (
	"errors"
	"path/filepath"
	"testing"

	"example.com/backend/examples/booking"
	"example.com/backend/examples/booking/internal/app"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
)

func loadConfig(t *testing.T) bearerapi.Config {
	t.Helper()
	var c bearerapi.Config
	if err := local.Load(filepath.Join("..", "..", "cmd", "api", "booking.yaml"), &c); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestLoadConfig(t *testing.T) {
	c := loadConfig(t)
	opts := app.Options()
	if opts.Owner != "booking" || opts.ServiceName != "booking-api" || opts.Scope != "booking.read" ||
		c.Postgres.Database != "booking" || c.Postgres.User != "booking_app" ||
		c.Identity.ClientID != "booking-web" || c.Identity.Audience != "booking-api" {
		t.Fatal("wrong owner, service or identity")
	}
	c.Postgres = postgres.Config{}
	if err := bearerapi.Run(t.Context(), opts, c, booking.Mount(nil)); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("expected PostgreSQL configuration check after validating server settings, got %v", err)
	}
}

func TestConfigValidation(t *testing.T) {
	for name, mutate := range map[string]func(*bearerapi.Config){
		"no_write_time":    func(c *bearerapi.Config) { c.TimeoutMillis = 600 },
		"short_drain":      func(c *bearerapi.Config) { c.ShutdownWaitMillis = 4000 },
		"empty_client_id":  func(c *bearerapi.Config) { c.Identity.ClientID = "" },
		"empty_audience":   func(c *bearerapi.Config) { c.Identity.Audience = "" },
		"empty_issuer":     func(c *bearerapi.Config) { c.Identity.Issuer = "" },
		"http_issuer":      func(c *bearerapi.Config) { c.Identity.Issuer = "http://127.0.0.1:9443/realms/test" },
		"empty_ca":         func(c *bearerapi.Config) { c.Identity.CAFile = "" },
		"padded_system_ca": func(c *bearerapi.Config) { c.Identity.CAFile = " system " },
		"missing_tls":      func(c *bearerapi.Config) { c.TLS.KeyFile = "" },
		"invalid_telemetry": func(c *bearerapi.Config) {
			c.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "https://collector.test:4318"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := loadConfig(t)
			cfg.Postgres = postgres.Config{}
			mutate(&cfg)
			err := bearerapi.Run(t.Context(), app.Options(), cfg, booking.Mount(nil))
			if !errors.Is(err, bearerapi.ErrConfig) {
				t.Fatalf("invalid configuration reached PostgreSQL: %v", err)
			}
			if name == "http_issuer" && !errors.Is(err, identity.ErrConfig) {
				t.Fatalf("invalid identity classification: %v", err)
			}
			if name == "invalid_telemetry" && !errors.Is(err, telemetry.ErrConfig) {
				t.Fatalf("invalid telemetry classification: %v", err)
			}
		})
	}
}
