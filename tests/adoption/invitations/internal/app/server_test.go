package app_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/adoption/invitations/internal/app"
	"example.com/backend/tests/adoption/invitations/internal/svc"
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

func denyAccess() app.Access {
	return app.Access{
		Auth: func(next http.HandlerFunc) http.HandlerFunc { return next },
		Authorize: func(context.Context, svc.Action) (svc.Actor, error) {
			return svc.Actor{}, svc.ErrForbidden
		},
	}
}

func TestRunValidatesBeforeOpeningPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	c := app.Config{Server: local.Server{ListenOn: "127.0.0.1:8443", MaxBytes: 4096, MaxConcurrent: 8, TimeoutMillis: 600, ShutdownWaitMillis: 5000}}
	if err := app.Run(ctx, c, web.Verifier{}, denyAccess()); !errors.Is(err, app.ErrConfig) {
		t.Fatalf("600 ms leaves no time for a write, got %v", err)
	}
	c.TimeoutMillis = 601
	if err := app.Run(ctx, c, web.Verifier{}, denyAccess()); !errors.Is(err, postgres.ErrConfig) {
		t.Fatalf("expected PostgreSQL configuration check after validating server settings, got %v", err)
	}
	for _, incomplete := range []app.Access{{Auth: denyAccess().Auth}, {Authorize: denyAccess().Authorize}} {
		if err := app.Run(ctx, c, web.Verifier{}, incomplete); !errors.Is(err, web.ErrTrust) {
			t.Fatalf("incomplete access checks should fail closed, got %v", err)
		}
	}
}
