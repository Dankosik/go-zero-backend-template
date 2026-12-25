package postgrestest

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
)

type Fixture struct {
	Address      string
	CAFile       string
	PasswordFile string
}

func (f Fixture) Config(owner, user string) postgres.Config {
	return postgres.Config{
		Address:      f.Address,
		Database:     owner,
		User:         user,
		PasswordFile: f.PasswordFile,
		CAFile:       f.CAFile,
		MaxConns:     1,
	}
}

func UnsetEnv(t testing.TB) {
	t.Helper()
	for _, entry := range os.Environ() {
		if key, _, _ := strings.Cut(entry, "="); strings.HasPrefix(key, "PG") {
			t.Setenv(key, "")
			if err := os.Unsetenv(key); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func WriteLoopbackCA(t testing.TB, dir, name string, dnsNames ...string) (string, *x509.Certificate) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		IsCA:                  true,
		BasicConstraintsValid: true,
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback, net.IPv4(192, 0, 2, 1)},
		DNSNames:              dnsNames,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := root.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	}()
	if err := root.WriteFile(name, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(dir, name), ca
}

func WriteFixture(t testing.TB, password string) Fixture {
	t.Helper()
	UnsetEnv(t)
	dir := t.TempDir()
	caFile, _ := WriteLoopbackCA(t, dir, "ca.pem")
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := root.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	}()
	if err := root.WriteFile("password", []byte(password), 0o600); err != nil {
		t.Fatal(err)
	}
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return Fixture{Address: addr, CAFile: caFile, PasswordFile: filepath.Join(dir, "password")}
}

func newUnreachablePool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	fix := WriteFixture(t, "test-secret\n")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, "test", fix.Config("test", "test_app"))
	if err != nil {
		t.Fatal(err)
	}
	return pool
}

func UnreachablePool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	pool := newUnreachablePool(t)
	t.Cleanup(pool.Close)
	return pool
}

func ClosedPool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	pool := newUnreachablePool(t)
	pool.Close()
	return pool
}

func IsClosedPool(ctx context.Context, pool *pgxpool.Pool) bool {
	probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 200*time.Millisecond)
	defer cancel()
	conn, err := pool.Acquire(probeCtx)
	if conn != nil {
		conn.Release()
		return false
	}
	return err != nil && strings.Contains(err.Error(), "closed pool")
}
