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
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback, net.IPv4(192, 0, 2, 1)},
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
	for _, tc := range []struct {
		host, ending string
		validSAN     bool
	}{
		{"127.0.0.1", "\r\n", true},
		{"::1", "\n", true},
		{"192.0.2.1", "", true},
		{"valkey.test", "", true},
		{"other.test", "", false},
		{"127.0.0.2", "", false},
	} {
		t.Run(tc.host, func(t *testing.T) {
			cfg := base
			cfg.Address = net.JoinHostPort(tc.host, "16379")
			cfg.PasswordFile = testFile(t, "password", filePassword+tc.ending)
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
				secure.ServerName != tc.host || !roots.Equal(secure.RootCAs) {
				t.Fatal("expected TLS with the configured CA and IP verification")
			}
			_, err := ca.Verify(x509.VerifyOptions{Roots: secure.RootCAs, DNSName: secure.ServerName})
			if tc.validSAN && err != nil || !tc.validSAN && !errors.As(err, new(x509.HostnameError)) {
				t.Fatalf("certificate verification for %s returned %v", tc.host, err)
			}
		})
	}
}

func TestNewClientBoundsEachPoolIndependently(t *testing.T) {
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
	client := newClient(t, cfg)
	opts := client.Options()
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
	client.AddHook(dial)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := client.Get(ctx, "missing").Err(); !errors.Is(err, io.EOF) || dial.calls.Load() != 1 {
		t.Fatalf("GET returned %v after %d dial attempts", err, dial.calls.Load())
	}
}

func requireRefusal(t *testing.T, owner string, cfg redis.Config) {
	t.Helper()
	client, err := redis.NewClient(owner, cfg)
	if client != nil {
		client.Close()
	}
	if client != nil || !errors.Is(err, redis.ErrConfig) {
		t.Fatalf("NewClient returned handle=%t, want only ErrConfig", client != nil)
	}
}

func TestNewClientRejectsInvalidTargets(t *testing.T) {
	base, _ := testConfig(t)
	for _, owner := range []string{"", "2service", "Upper", "../other", "service?user=other", strings.Repeat("x", 32)} {
		t.Run("owner_"+owner, func(t *testing.T) {
			cfg := base
			cfg.User = owner + "_display"
			requireRefusal(t, owner, cfg)
		})
	}
	for _, user := range []string{"", "default", "other_display", "service2_admin", "service2_display\n"} {
		t.Run("user_"+user, func(t *testing.T) {
			cfg := base
			cfg.User = user
			requireRefusal(t, "service2", cfg)
		})
	}
	for _, addr := range []string{
		"", "0.0.0.0:6379", "[::]:6379", "127.0.0.1", "127.0.0.1:0", "127.0.0.1:06379",
		"[::1%lo0]:6379", "redis://127.0.0.1:6379", "127.0.0.1:6379?max_retries=5",
		"valkey.test,other.test:6379", "user@valkey.test:6379", "VALKEY.test:6379",
	} {
		t.Run("address_"+addr, func(t *testing.T) {
			cfg := base
			cfg.Address = addr
			requireRefusal(t, "service2", cfg)
		})
	}
	for _, limit := range []int{-1, 0} {
		cfg := base
		cfg.MaxConns = limit
		requireRefusal(t, "service2", cfg)
	}
	if math.MaxInt > math.MaxInt32 {
		base.MaxConns = math.MaxInt
		requireRefusal(t, "service2", base)
	}
}

func TestNewClientRequiresExternalCAAndSingleLinePassword(t *testing.T) {
	base, _ := testConfig(t)
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.Symlink(base.CAFile, "system"); err != nil {
		t.Fatal(err)
	}
	for name, path := range map[string]string{
		"unset": "", "directory": dir, "inline": filePassword,
		"missing": filepath.Join(dir, "missing"), "empty": testFile(t, "empty", ""),
	} {
		t.Run(name, func(t *testing.T) {
			cfg := base
			cfg.CAFile = path
			requireRefusal(t, "service2", cfg)
			cfg = base
			cfg.PasswordFile = path
			requireRefusal(t, "service2", cfg)
		})
	}
	for name, contents := range map[string]string{
		"blank": " \t\r\n", "multiline": "first\nsecond", "CR": "first\rsecond", "bare CR": "first\r",
		"NUL": "first\x00second", "multiple endings": "first\n\n",
	} {
		t.Run(name, func(t *testing.T) {
			cfg := base
			cfg.PasswordFile = testFile(t, "password", contents)
			requireRefusal(t, "service2", cfg)
		})
	}
	for _, path := range []string{"system", testFile(t, "ca.pem", "invalid certificate")} {
		cfg := base
		cfg.CAFile = path
		requireRefusal(t, "service2", cfg)
	}
}
