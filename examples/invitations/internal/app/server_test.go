package app_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

func validConfig() app.Config {
	c := app.Config{ListenOn: "127.0.0.1:8443", MaxBytes: 4096, MaxConcurrent: 8, TimeoutMillis: 2000, ShutdownWaitMillis: 5000}
	c.TeamID = "10000000-0000-4000-8000-000000000001"
	c.Identity.TrustSource = identity.TrustSource{
		Issuer: "https://127.0.0.1:9443/realms/test",
		CAFile: "/config/issuer.crt",
	}
	c.Identity.Profile = identity.Profile{ClientID: "team-web", Audience: "team-api"}
	return c
}

func TestServerRequiresEnoughTimeToWrite(t *testing.T) {
	c := validConfig()
	c.TimeoutMillis = 600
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
	for name, mutate := range map[string]func(*app.Config){
		"empty_client_id": func(c *app.Config) { c.Identity.ClientID = "" },
		"http_issuer":     func(c *app.Config) { c.Identity.Issuer = "http://127.0.0.1:9443/realms/test" },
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

func TestRunValidatesBeforeOpeningPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	c := validConfig()
	c.TimeoutMillis = 600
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
	badID := c
	badID.TeamID = "invalid"
	if err := app.Run(ctx, badID, nil); !errors.Is(err, app.ErrConfig) {
		t.Errorf("invalid team reached PostgreSQL setup: %v", err)
	}
	badID = c
	badID.Identity.Issuer = "http://127.0.0.1:9443/realms/test"
	if err := app.Run(ctx, badID, nil); !errors.Is(err, app.ErrConfig) || !errors.Is(err, identity.ErrConfig) {
		t.Fatalf("invalid identity config was not rejected before opening PostgreSQL: %v", err)
	} else if _, cause := app.Failure(err); cause != identity.ErrConfig.Error() {
		t.Errorf("identity failure reported as %s", cause)
	}
	if err := app.Run(ctx, c, nil); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("expected PostgreSQL configuration check after validating server settings, got %v", err)
	}
	c.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "https://collector.test:4318"}
	if err := app.Run(ctx, c, nil); !errors.Is(err, app.ErrConfig) {
		t.Fatalf("invalid telemetry config was not rejected before opening PostgreSQL: %v", err)
	}
}

func TestLoadConfigRejectsDuplicateFlag(t *testing.T) {
	const cfgPath = "../../cmd/api/invitations.yaml"
	if _, err := app.LoadConfig([]string{"-f", cfgPath}); err != nil {
		t.Fatalf("LoadConfig valid yaml = %v", err)
	}
	for _, args := range [][]string{
		nil,
		{"-f", ""},
		{"-f", "   "},
		{"-f", cfgPath, "-f", cfgPath},
		{"-f", cfgPath, "extra"},
	} {
		if _, err := app.LoadConfig(args); !errors.Is(err, app.ErrConfig) {
			t.Fatalf("LoadConfig(%v) = %v, want app.ErrConfig", args, err)
		}
	}
}
