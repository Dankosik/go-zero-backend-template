//go:build integration

package probe_test

import (
	"context"
	"crypto/x509"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"

	"example.com/backend/internal/platform/postgres"
)

func TestDNSLogin(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	role := os.Getenv("LOGIN")
	open, other := postgres.NewPool, "notes_migrator"
	if role == "notes_migrator" {
		open, other = postgres.NewMigrationPool, "notes_app"
	}
	connect := func(cfg postgres.Config) error {
		pool, err := open(ctx, "notes", cfg)
		if err != nil {
			return err
		}
		defer pool.Close()
		var ok bool
		err = pool.QueryRow(ctx, `SELECT ssl AND current_database()='notes' AND session_user::text=$1 AND current_user::text=$1
			FROM pg_stat_ssl WHERE pid=pg_backend_pid()`, role).Scan(&ok)
		if err == nil && !ok {
			t.Fatalf("unexpected TLS session or database identity for %s", role)
		}
		return err
	}
	cfg := postgres.Config{
		Address: "postgres.test:5432", Database: "notes", User: role, MaxConns: 1,
		CAFile: "/run/login/ca.crt", PasswordFile: "/run/login/password",
	}
	if err := connect(cfg); err != nil {
		t.Fatalf("%s login failed: %T (%s)", role, err, sqlState(err))
	}
	wrong := cfg
	wrong.Address = "other.test:5432"
	if err, ok := errors.AsType[x509.HostnameError](connect(wrong)); !ok || err.Host != "other.test" {
		t.Fatal("expected a DNS SAN mismatch at the same IP")
	}
	wrong = cfg
	wrong.CAFile = "/run/login/wrong.crt"
	if _, ok := errors.AsType[x509.UnknownAuthorityError](connect(wrong)); !ok {
		t.Fatal("expected an untrusted server certificate")
	}
	wrong = cfg
	wrong.PasswordFile = "/run/login/wrong.password"
	if code := sqlState(connect(wrong)); code != pgerrcode.InvalidPassword {
		t.Fatalf("expected rejected credentials, got %s", code)
	}
	wrong = cfg
	wrong.User = other
	if !errors.Is(connect(wrong), postgres.ErrConfig) {
		t.Fatal("expected wrong role to fail before dialing")
	}
	t.Setenv("PGSSLMODE", "disable")
	if !errors.Is(connect(cfg), postgres.ErrConfig) {
		t.Fatal("expected ambient PG settings to fail before dialing")
	}
}
