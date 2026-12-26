package bearerapi_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/runtime/oteltest"
)

func TestFailedAssemblyReleasesResources(t *testing.T) {
	oteltest.IsolateGlobals(t)
	fix := postgrestest.WriteFixture(t, "app-pass-canary\n")
	opts := bearerapi.Options{Owner: "orders", ServiceName: "orders-api", Scope: "orders.read", StartupTimeout: time.Second, WriteReserve: time.Second}
	cfg := bearerapi.Config{ListenOn: "127.0.0.1:8443", MaxBytes: 4096, MaxConcurrent: 8, TimeoutMillis: 2000, ShutdownWaitMillis: 5000, Postgres: fix.Config("orders", "orders_app")}
	cfg.TLS.CertFile, cfg.TLS.KeyFile = "cert.pem", "key.pem"
	cfg.Identity.ClientID, cfg.Identity.Audience = "orders-web", "orders-api"
	cfg.Identity.CAFile, cfg.Identity.Issuer = fix.CAFile, "https://issuer.example.org"
	for name, mutate := range map[string]func(*bearerapi.Options){
		"scope":   func(o *bearerapi.Options) { o.Scope = "orders.read orders.write" },
		"service": func(o *bearerapi.Options) { o.ServiceName = "invalid name" },
		"timeout": func(o *bearerapi.Options) { o.StartupTimeout = 0 },
		"reserve": func(o *bearerapi.Options) { o.WriteReserve = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			invalid := opts
			mutate(&invalid)
			err := bearerapi.Run(t.Context(), invalid, cfg, func(*http.ServeMux, *pgxpool.Pool, bearerapi.Config, *proc.Scope) (pgapi.Checks, error) {
				t.Fatal("invalid options reached mount")
				return pgapi.Checks{}, nil
			})
			if !errors.Is(err, bearerapi.ErrConfig) {
				t.Fatalf("invalid options: %v", err)
			}
		})
	}
	for _, failure := range []string{"mount", "missing_schema", "missing_access", "extra"} {
		t.Run(failure, func(t *testing.T) {
			var closes, probes int
			failed := errors.New("assembly refused")
			err := bearerapi.Run(t.Context(), opts, cfg, func(_ *http.ServeMux, pool *pgxpool.Pool, _ bearerapi.Config, extra *proc.Scope) (pgapi.Checks, error) {
				if err := extra.OnClose(func() {
					closes++
					if postgrestest.IsClosedPool(t.Context(), pool) {
						t.Error("early close")
					}
				}); err != nil {
					t.Fatal(err)
				}
				if err := extra.Require(func(context.Context) error { probes++; return failed }); err != nil {
					t.Fatal(err)
				}
				accepted := func(context.Context) error { return nil }
				checks := pgapi.Checks{Schema: accepted, Access: accepted}
				switch failure {
				case "mount":
					return checks, failed
				case "missing_schema":
					checks.Schema = nil
				case "missing_access":
					checks.Access = nil
				}
				return checks, nil
			})
			if err == nil || closes != 1 {
				t.Fatalf("startup returned %v, released %d times", err, closes)
			}
			if failure == "extra" {
				if probes != 1 || !errors.Is(err, failed) {
					t.Fatalf("extra probes=%d err=%v", probes, err)
				}
			} else if probes != 0 {
				t.Fatal("checked resources with incomplete assembly")
			}
		})
	}
}
