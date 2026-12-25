package redis_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"math"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"

	"example.com/backend/internal/platform/redis"
)

const filePassword = " literal+%?&user=other@host "

func testFile(t *testing.T, name, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func testConfig(t *testing.T) (redis.Config, *x509.Certificate) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true,
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback},
		DNSNames:    []string{"valkey.test"},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	data := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return redis.Config{
		Address: "127.0.0.1:16379", User: "service2_display", MaxConns: 4,
		CAFile:       testFile(t, "cache CA.pem", string(data)),
		PasswordFile: testFile(t, "password", filePassword+"\r\n"),
	}, ca
}

func newClient(t *testing.T, cfg redis.Config) *goredis.Client {
	t.Helper()
	client, err := redis.NewClient("service2", cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	return client
}

func TestNewClientPinsAddressCredentialsAndTrust(t *testing.T) {
	base, ca := testConfig(t)
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	for _, host := range []string{"127.0.0.1", "::1", "valkey.test"} {
		t.Run(host, func(t *testing.T) {
			cfg := base
			cfg.Address = net.JoinHostPort(host, "16379")
			client := newClient(t, cfg)
			opts := client.Options()
			if opts.Network != "tcp" || opts.Addr != cfg.Address || opts.Username != cfg.User || opts.Password != filePassword {
				t.Fatal("expected the selected address, display role and literal file password")
			}
			if strings.Contains(client.String(), "literal") || strings.Contains(client.String(), cfg.PasswordFile) {
				t.Fatal("client description disclosed the password or its source")
			}
			secure := opts.TLSConfig
			if secure == nil || secure.InsecureSkipVerify || secure.MinVersion < tls.VersionTLS12 ||
				secure.ServerName != host || !roots.Equal(secure.RootCAs) {
				t.Fatal("expected TLS with the configured CA and host verification")
			}
		})
	}
}

type failedDial struct {
	calls atomic.Int32
}

func (d *failedDial) DialHook(goredis.DialHook) goredis.DialHook {
	return func(context.Context, string, string) (net.Conn, error) {
		d.calls.Add(1)
		return nil, io.EOF
	}
}

func (*failedDial) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return next
}

func (*failedDial) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return next
}

func TestNewClientUsesOneBoundedAttempt(t *testing.T) {
	cfg, _ := testConfig(t)
	large := newClient(t, cfg)
	cfg.MaxConns = 1
	small := newClient(t, cfg)
	for _, tc := range []struct {
		client       *goredis.Client
		limit, dials int
	}{
		{large, 4, 2},
		{small, 1, 1},
	} {
		opts := tc.client.Options()
		if opts.PoolSize != tc.limit || opts.MaxActiveConns != tc.limit || opts.MaxConcurrentDials != tc.dials {
			t.Errorf("limit %d yielded pool %d, active %d, concurrent dials %d",
				tc.limit, opts.PoolSize, opts.MaxActiveConns, opts.MaxConcurrentDials)
		}
		stats := tc.client.PoolStats()
		if stats.TotalConns != 0 || opts.MinIdleConns != 0 || stats.PipelineStats != nil {
			t.Error("expected lazy connections and no separate pipeline pool")
		}
	}

	opts := large.Options()
	if opts.Protocol != 3 || !opts.DisableIdentity || opts.MaintNotificationsConfig == nil ||
		opts.MaintNotificationsConfig.Mode != maintnotifications.ModeDisabled {
		t.Fatal("expected RESP3 without identity or maintenance commands")
	}
	if !opts.ContextTimeoutEnabled || opts.PoolTimeout != 15*time.Millisecond || opts.DialTimeout != 100*time.Millisecond ||
		opts.ReadTimeout != 120*time.Millisecond || opts.WriteTimeout != 90*time.Millisecond {
		t.Fatal("expected context deadlines and bounded pool, dial, read and write operations")
	}
	if opts.MaxRetries != 0 || opts.DialerRetries != 1 {
		t.Fatalf("command retries %d, dial attempts %d", opts.MaxRetries, opts.DialerRetries)
	}
	dial := new(failedDial)
	large.AddHook(dial)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := large.Get(ctx, "missing").Err(); !errors.Is(err, io.EOF) || dial.calls.Load() != 1 {
		t.Fatalf("GET returned %v after %d dial attempts", err, dial.calls.Load())
	}
}

func TestNewClientRejectsInvalidConfig(t *testing.T) {
	base, _ := testConfig(t)
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.Symlink(base.CAFile, "system"); err != nil {
		t.Fatal(err)
	}
	requireRefusal := func(t *testing.T, owner string, cfg redis.Config) {
		t.Helper()
		client, err := redis.NewClient(owner, cfg)
		if client != nil {
			client.Close()
		}
		if client != nil || !errors.Is(err, redis.ErrConfig) {
			t.Fatalf("NewClient returned handle=%t, err=%v, want only ErrConfig", client != nil, err)
		}
	}
	for _, owner := range []string{"", "2service", "Upper", strings.Repeat("x", 32)} {
		cfg := base
		cfg.User = owner + "_display"
		requireRefusal(t, owner, cfg)
	}
	for _, user := range []string{"", "default", "other_display", "service2_admin"} {
		cfg := base
		cfg.User = user
		requireRefusal(t, "service2", cfg)
	}
	for _, addr := range []string{"", "redis://127.0.0.1:6379"} {
		cfg := base
		cfg.Address = addr
		requireRefusal(t, "service2", cfg)
	}
	for _, limit := range []int{-1, 0} {
		cfg := base
		cfg.MaxConns = limit
		requireRefusal(t, "service2", cfg)
	}
	if math.MaxInt > math.MaxInt32 {
		cfg := base
		cfg.MaxConns = math.MaxInt
		requireRefusal(t, "service2", cfg)
	}
	for _, caPath := range []string{"", "system", testFile(t, "ca.pem", "invalid certificate")} {
		cfg := base
		cfg.CAFile = caPath
		requireRefusal(t, "service2", cfg)
	}
	for _, passPath := range []string{"", filepath.Join(dir, "missing"), testFile(t, "empty", "")} {
		cfg := base
		cfg.PasswordFile = passPath
		requireRefusal(t, "service2", cfg)
	}
}
