package app_test

import (
	"errors"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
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
			err := bearerapi.Run(t.Context(), app.Options(), c, app.Mount(svc.NoDelivery))
			if !errors.Is(err, bearerapi.ErrConfig) {
				t.Fatalf("invalid configuration reached PostgreSQL: %v", err)
			}
			_, cause := bearerapi.Failure(err)
			switch name {
			case "http_issuer", "empty_client_id":
				if !errors.Is(err, identity.ErrConfig) || cause != identity.ErrConfig.Error() {
					t.Fatalf("identity configuration error: %v, cause=%s", err, cause)
				}
			case "invalid_telemetry":
				if !errors.Is(err, telemetry.ErrConfig) || cause != telemetry.ErrConfig.Error() {
					t.Fatalf("telemetry configuration error: %v, cause=%s", err, cause)
				}
			}
		})
	}
	if err := bearerapi.Run(t.Context(), app.Options(), validConfig(), app.Mount(nil)); !errors.Is(err, bearerapi.ErrConfig) {
		t.Fatal("missing delivery profile did not prevent startup")
	}
	attach := func(*proc.Scope, *pgxpool.Pool) (svc.EnqueueMailTx, error) {
		t.Fatal("attached mail before validating routes")
		return nil, proc.ErrRegistration
	}
	if err := bearerapi.Run(t.Context(), app.Options(), validConfig(), app.MountWithMail(attach, nil)); !errors.Is(err, bearerapi.ErrConfig) {
		t.Fatal("missing resend registration did not prevent startup")
	}
	if err := bearerapi.Run(t.Context(), app.Options(), validConfig(), app.Mount(svc.NoDelivery)); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("expected PostgreSQL configuration check after validating server settings, got %v", err)
	}
}

func TestRequiredDelivery(t *testing.T) {
	pool, err := pgxpool.New(t.Context(), "postgres://127.0.0.1:1/invitations")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	mount := func(profile svc.Profile) error {
		resources, err := proc.Assemble(func(extra *proc.Scope) error {
			_, err := app.Mount(profile)(http.NewServeMux(), pool, validConfig(), extra)
			return err
		})
		resources.Close()
		return err
	}
	if err := mount(svc.NoDelivery); err != nil {
		t.Fatal(err)
	}
	if err := mount(svc.WithDelivery(nil)); !errors.Is(err, proc.ErrRegistration) {
		t.Fatalf("missing producer returned %v", err)
	}
	for _, failure := range []error{nil, errors.New("producer unavailable")} {
		err := mount(svc.WithDelivery(func(*proc.Scope, *pgxpool.Pool) (svc.EnqueueTx, error) {
			return nil, failure
		}))
		if err == nil || failure != nil && !errors.Is(err, failure) {
			t.Fatalf("invalid producer returned %v", err)
		}
	}
}
