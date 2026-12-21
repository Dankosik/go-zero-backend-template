//go:build data

package app_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"testing"
	"time"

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
			t.Fatalf("inspect application sessions: %T", err)
		}
		return active
	}
	if hasSession() {
		t.Fatal("expected an isolated application login")
	}
	var connected bool
	verifier := web.Verifier{
		Ready: func(context.Context) bool {
			connected = hasSession()
			return true
		},
		Authenticate: func(*http.Request) (*http.Request, error) { return nil, nil },
	}
	err = app.Run(ctx, c, verifier, denyAccess())
	if !errors.Is(err, web.ErrListen) || !connected {
		t.Fatalf("expected a session before bind failure, connected=%t, err=%v", connected, err)
	}
	for deadline := time.Now().Add(time.Second); hasSession(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("Run retained a PostgreSQL session after bind failure")
		}
	}
}
