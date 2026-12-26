package app_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

func validConfig() app.Config {
	c := app.Config{ListenOn: "127.0.0.1:8443", MaxBytes: 4096, MaxConcurrent: 8, TimeoutMillis: 601, ShutdownWaitMillis: 5000, TeamID: "10000000-0000-4000-8000-000000000001"}
	c.TLS.CertFile, c.TLS.KeyFile = "server.pem", "server.key"
	c.Identity.TrustSource = identity.TrustSource{Issuer: "https://127.0.0.1:9443/realms/test", CAFile: "/config/issuer.crt"}
	c.Identity.Profile = identity.Profile{ClientID: "team-web", Audience: "team-api"}
	return c
}

func TestRunValidatesBeforeOpeningPostgres(t *testing.T) {
	for name, mutate := range map[string]func(*app.Config){
		"invalid_team":    func(c *app.Config) { c.TeamID = "bad" },
		"no_write_time":   func(c *app.Config) { c.TimeoutMillis = 600 },
		"short_drain":     func(c *app.Config) { c.TimeoutMillis, c.ShutdownWaitMillis = 2000, 4000 },
		"empty_client_id": func(c *app.Config) { c.Identity.ClientID = "" },
		"http_issuer":     func(c *app.Config) { c.Identity.Issuer = "http://127.0.0.1:9443/realms/test" },
		"missing_tls":     func(c *app.Config) { c.TLS.KeyFile = "" },
		"invalid_telemetry": func(c *app.Config) {
			c.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "https://collector.test:4318"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := validConfig()
			mutate(&c)
			err := bearerapi.Run(t.Context(), app.Options(), c, app.Mount(nil))
			if !errors.Is(err, bearerapi.ErrConfig) {
				t.Fatalf("invalid configuration reached PostgreSQL: %v", err)
			}
			if (name == "http_issuer" || name == "empty_client_id") && !errors.Is(err, identity.ErrConfig) {
				t.Fatalf("expected identity configuration error, got %v", err)
			}
		})
	}
	for _, delivery := range []*app.Delivery{nil, {AccessSQL: "SELECT true"}, {Enqueue: func(context.Context, pgx.Tx, string) error { return nil }}} {
		mount := app.Mount(func() (*app.Delivery, error) { return delivery, nil })
		if err := bearerapi.Run(t.Context(), app.Options(), validConfig(), mount); !errors.Is(err, bearerapi.ErrConfig) {
			t.Fatal("incomplete delivery must stop startup before opening PostgreSQL")
		}
	}
	failed := app.Mount(func() (*app.Delivery, error) {
		return &app.Delivery{AccessSQL: "SELECT true", Enqueue: func(context.Context, pgx.Tx, string) error { return nil }}, errors.New("producer unavailable")
	})
	if err := bearerapi.Run(t.Context(), app.Options(), validConfig(), failed); !errors.Is(err, bearerapi.ErrConfig) {
		t.Fatal("delivery factory error did not prevent startup")
	}
	if err := bearerapi.Run(t.Context(), app.Options(), validConfig(), app.Mount(nil)); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("expected PostgreSQL configuration check after validating server settings, got %v", err)
	}
}
