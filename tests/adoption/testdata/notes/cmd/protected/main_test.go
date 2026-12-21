//go:build messaging

package main

import (
	"context"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/testkit/mtls"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/pgtest"
	"github.com/jackc/pgx/v5"
)

func TestStartupReleasesSession(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../..", "notes", "app")
	db, err := pgx.Connect(t.Context(), cluster.AdminDSN("notes"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(t.Context())
	dir := t.TempDir()
	if err := mtls.Write(dir); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	c := config{
		Server:    local.Server{ListenOn: listener.Addr().String(), TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 4550},
		Postgres:  cluster.Config("notes_app"),
		TLS:       web.TLS{CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"},
		TokenFile: dir + "/token",
	}
	gate := cluster.Gate(t, "notes_app")
	gate.Hold()
	limited := c
	limited.Postgres = gate.Config
	startup, cancel := local.Startup(250 * time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- run(startup, limited) }()
	gate.Wait(t)
	err = <-done
	gate.Drop()
	if !errors.Is(startup.Err(), context.DeadlineExceeded) || !errors.Is(err, context.DeadlineExceeded) || failure(err) != "startup_timeout" {
		t.Fatal("startup timeout lost its cause")
	}
	connectionGate := cluster.Gate(t, "notes_app")
	connectionGate.Hold()
	limited.Postgres = connectionGate.Config
	longer, stop := local.Startup(3 * time.Second)
	defer stop()
	go func() { done <- run(longer, limited) }()
	connectionGate.Wait(t)
	err = <-done
	connectionGate.Drop()
	if longer.Err() != nil || failure(err) != "postgres_unavailable" {
		t.Fatalf("connection timeout classified as %s while startup context was %v", failure(err), longer.Err())
	}
	for _, want := range []error{web.ErrTrust, web.ErrListen} {
		if want == web.ErrListen {
			if err := os.WriteFile(c.TokenFile, []byte(`{"token":"temporary-secret-for-this-test","expires":4102444800}`), 0600); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		err := run(ctx, c)
		if !errors.Is(err, want) {
			t.Fatalf("expected %v, got %v", want, err)
		}
		for {
			var alive bool
			if err := db.QueryRow(ctx, "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE usename='notes_app')").Scan(&alive); err != nil {
				t.Fatal(err)
			}
			if !alive {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
	}
}
