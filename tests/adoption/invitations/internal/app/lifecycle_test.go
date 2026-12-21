//go:build data

package app_test

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/adoption/invitations/internal/app"
)

func TestRunClosesPoolOnBindFailure(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	c := app.Config{
		Server: local.Server{ListenOn: listener.Addr().String(), TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 8, ShutdownWaitMillis: 5000},
		Postgres: postgres.Config{
			Address: "127.0.0.1:5432", Database: "invitations", User: "invitations_app", MaxConns: 1,
			PasswordFile: "/run/probe/invitations_app", CAFile: "/run/probe/ca.crt",
		},
		TLS: web.TLS{CertFile: "/run/probe/server.crt", KeyFile: "/run/probe/server.key"},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	observer, err := postgres.NewPool(ctx, "invitations", c.Postgres)
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close()
	hasSession := func() bool {
		t.Helper()
		var active bool
		err := observer.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_stat_activity
			WHERE usename = current_user AND pid <> pg_backend_pid())`).Scan(&active)
		if err != nil {
			t.Errorf("inspect application sessions: %T", err)
		}
		return active
	}
	if hasSession() {
		t.Fatal("expected an isolated application login")
	}
	c.TeamID = "10000000-0000-4000-8000-000000000001"
	c.Identity.ClientID, c.Identity.Audience = "team-web", "team-api"
	c.Identity.CAFile = "/run/probe/api.crt"
	cert, err := tls.LoadX509KeyPair(c.TLS.CertFile, c.TLS.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	provider := identitytest.New(t, c.Identity.ClientID, c.Identity.Audience, "invitations.get")
	var connected atomic.Bool
	var connections atomic.Int32
	issuer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connected.Store(hasSession())
		provider.ServeHTTP(w, r)
	}))
	issuer.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	issuer.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			connections.Add(1)
		case http.StateClosed:
			connections.Add(-1)
		}
	}
	issuer.StartTLS()
	defer issuer.Close()
	c.Identity.Issuer = issuer.URL + "/realms/test"
	for _, failure := range []error{web.ErrTrust, web.ErrListen} {
		cfg := c
		if failure == web.ErrTrust {
			cfg.TLS.KeyFile = "/run/probe/missing.key"
		}
		connected.Store(false)
		err = app.Run(ctx, cfg, nil)
		if !errors.Is(err, failure) || !connected.Load() {
			t.Fatalf("expected a session before %v, got %v", failure, err)
		}
		for deadline := time.Now().Add(time.Second); hasSession() || connections.Load() != 0; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("PostgreSQL or issuer connection survived %v", failure)
			}
		}
	}
}
