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
	"slices"
	"strings"
	"sync"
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
		Address: "127.0.0.1:16379", User: "service2_cache", MaxConns: 4,
		CAFile:       testFile(t, "cache CA.pem", string(data)),
		PasswordFile: testFile(t, "password", filePassword+"\r\n"),
	}, ca
}

func newClient(t *testing.T, cfg redis.Config) *goredis.Client {
	t.Helper()
	client, err := redis.NewClient(cfg)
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
				t.Fatal("expected the selected address, role, and literal file password")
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

	t.Run("arbitrary_acl_roles", func(t *testing.T) {
		for _, user := range []string{"a", "notes_display", "orders-cache", "worker_01", "a" + strings.Repeat("b", 62)} {
			cfg := base
			cfg.User = user
			client := newClient(t, cfg)
			if client.Options().Username != user {
				t.Fatalf("username = %q, want %q", client.Options().Username, user)
			}
		}
	})

	t.Run("system_roots", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Symlink(base.CAFile, filepath.Join(dir, "system")); err != nil {
			t.Fatal(err)
		}
		t.Chdir(dir)
		cfg := base
		cfg.Address = "valkey.test:16379"
		cfg.CAFile = "system"
		client := newClient(t, cfg)
		wantSystem, err := x509.SystemCertPool()
		if err != nil {
			t.Fatal(err)
		}
		secure := client.Options().TLSConfig
		if secure == nil || secure.InsecureSkipVerify || secure.MinVersion < tls.VersionTLS12 ||
			secure.ServerName != "valkey.test" || !wantSystem.Equal(secure.RootCAs) || roots.Equal(secure.RootCAs) {
			t.Fatal("CAFile=system did not load host system roots independently of local files")
		}
	})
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

type commandHook struct {
	mu       sync.Mutex
	commands []string
	values   map[string]string
}

func (*commandHook) DialHook(goredis.DialHook) goredis.DialHook {
	return func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("unexpected dial")
	}
}

func (h *commandHook) ProcessHook(goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		if err := ctx.Err(); err != nil {
			cmd.SetErr(err)
			return err
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		h.commands = append(h.commands, cmd.Name())
		switch c := cmd.(type) {
		case *goredis.StringCmd:
			key, _ := c.Args()[1].(string)
			val, ok := h.values[key]
			if !ok {
				c.SetErr(goredis.Nil)
				return goredis.Nil
			}
			c.SetVal(val)
			return nil
		case *goredis.StatusCmd:
			key, _ := c.Args()[1].(string)
			val, _ := c.Args()[2].(string)
			h.values[key] = val
			c.SetVal("OK")
			return nil
		case *goredis.IntCmd:
			key, _ := c.Args()[1].(string)
			var removed int64
			if _, ok := h.values[key]; ok {
				delete(h.values, key)
				removed = 1
			}
			c.SetVal(removed)
			return nil
		default:
			err := errors.New("unexpected command")
			cmd.SetErr(err)
			return err
		}
	}
}

func (*commandHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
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

	t.Run("hook_roundtrip_and_canceled_context", func(t *testing.T) {
		hooked := newClient(t, cfg)
		hook := &commandHook{values: map[string]string{}}
		hooked.AddHook(hook)
		if err := hooked.Get(ctx, "k").Err(); !errors.Is(err, goredis.Nil) {
			t.Fatalf("cold GET = %v, want redis.Nil", err)
		}
		if err := hooked.Set(ctx, "k", "v", time.Second).Err(); err != nil {
			t.Fatalf("SET = %v", err)
		}
		if got, err := hooked.Get(ctx, "k").Result(); err != nil || got != "v" {
			t.Fatalf("warm GET = (%q, %v), want (\"v\", nil)", got, err)
		}
		if removed, err := hooked.Del(ctx, "k").Result(); err != nil || removed != 1 {
			t.Fatalf("DEL = (%d, %v), want (1, nil)", removed, err)
		}
		canceled, stop := context.WithCancel(t.Context())
		stop()
		if err := hooked.Get(canceled, "k").Err(); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled GET = %v, want context.Canceled", err)
		}
		if !slices.Equal(hook.commands, []string{"get", "set", "get", "del"}) {
			t.Fatalf("commands = %v, want [get set get del]", hook.commands)
		}
	})
}

func TestNewClientAppliesCustomTimeouts(t *testing.T) {
	base, _ := testConfig(t)

	t.Run("all_overridden", func(t *testing.T) {
		cfg := base
		cfg.PoolTimeoutMillis = 25
		cfg.DialTimeoutMillis = 250
		cfg.ReadTimeoutMillis = 300
		cfg.WriteTimeoutMillis = 180
		opts := newClient(t, cfg).Options()
		if opts.PoolTimeout != 25*time.Millisecond || opts.DialTimeout != 250*time.Millisecond ||
			opts.ReadTimeout != 300*time.Millisecond || opts.WriteTimeout != 180*time.Millisecond {
			t.Fatalf("unexpected custom timeouts: pool=%v dial=%v read=%v write=%v",
				opts.PoolTimeout, opts.DialTimeout, opts.ReadTimeout, opts.WriteTimeout)
		}
	})

	t.Run("partial_override_preserves_defaults", func(t *testing.T) {
		cfg := base
		cfg.ReadTimeoutMillis = 500
		opts := newClient(t, cfg).Options()
		if opts.PoolTimeout != 15*time.Millisecond || opts.DialTimeout != 100*time.Millisecond ||
			opts.ReadTimeout != 500*time.Millisecond || opts.WriteTimeout != 90*time.Millisecond {
			t.Fatalf("unexpected mixed timeouts: pool=%v dial=%v read=%v write=%v",
				opts.PoolTimeout, opts.DialTimeout, opts.ReadTimeout, opts.WriteTimeout)
		}
	})

	t.Run("max_duration_boundary_accepted", func(t *testing.T) {
		const maxMillis = math.MaxInt64 / int64(time.Millisecond)
		cfg := base
		cfg.PoolTimeoutMillis = maxMillis
		cfg.DialTimeoutMillis = maxMillis
		cfg.ReadTimeoutMillis = maxMillis
		cfg.WriteTimeoutMillis = maxMillis
		want := time.Duration(maxMillis) * time.Millisecond
		opts := newClient(t, cfg).Options()
		if opts.PoolTimeout != want || opts.DialTimeout != want || opts.ReadTimeout != want || opts.WriteTimeout != want {
			t.Fatalf("max boundary timeouts = (%v, %v, %v, %v), want all %v",
				opts.PoolTimeout, opts.DialTimeout, opts.ReadTimeout, opts.WriteTimeout, want)
		}
	})
}

func TestNewClientRejectsInvalidConfig(t *testing.T) {
	base, _ := testConfig(t)
	dir := t.TempDir()
	const canary = "redisConfigSecretCanary91"
	requireRefusal := func(t *testing.T, cfg redis.Config) string {
		t.Helper()
		client, err := redis.NewClient(cfg)
		if client != nil {
			_ = client.Close()
		}
		if client != nil || !errors.Is(err, redis.ErrConfig) {
			t.Fatalf("NewClient returned handle=%t, err=%v, want only ErrConfig", client != nil, err)
		}
		if strings.Contains(err.Error(), canary) {
			t.Fatalf("error disclosed sensitive input: %q", err.Error())
		}
		return err.Error()
	}
	for _, user := range []string{"", "2service", "-role", "_role", "Upper", "bad role", "role\n", "a" + strings.Repeat("x", 63)} {
		cfg := base
		cfg.User = user
		requireRefusal(t, cfg)
	}
	for _, addr := range []string{"", "redis://127.0.0.1:6379"} {
		cfg := base
		cfg.Address = addr
		requireRefusal(t, cfg)
	}
	for _, limit := range []int{-1, 0} {
		cfg := base
		cfg.MaxConns = limit
		requireRefusal(t, cfg)
	}
	if math.MaxInt > math.MaxInt32 {
		cfg := base
		cfg.MaxConns = math.MaxInt
		requireRefusal(t, cfg)
	}
	const overflowMillis = math.MaxInt64/int64(time.Millisecond) + 1
	for _, bad := range []int64{-1, overflowMillis} {
		for _, tc := range []struct {
			field  string
			mutate func(*redis.Config)
		}{
			{"PoolTimeoutMillis", func(c *redis.Config) { c.PoolTimeoutMillis = bad }},
			{"DialTimeoutMillis", func(c *redis.Config) { c.DialTimeoutMillis = bad }},
			{"ReadTimeoutMillis", func(c *redis.Config) { c.ReadTimeoutMillis = bad }},
			{"WriteTimeoutMillis", func(c *redis.Config) { c.WriteTimeoutMillis = bad }},
			{"PoolTimeoutMillis", func(c *redis.Config) {
				c.PoolTimeoutMillis = bad
				c.DialTimeoutMillis = bad
			}},
		} {
			cfg := base
			tc.mutate(&cfg)
			got := requireRefusal(t, cfg)
			want := tc.field + " (milliseconds): redis_config"
			if got != want {
				t.Errorf("NewClient error = %q, want %q", got, want)
			}
		}
	}
	for _, caPath := range []string{"", filepath.Join(dir, "missing-"+canary), testFile(t, "ca.pem", "invalid "+canary)} {
		cfg := base
		cfg.CAFile = caPath
		requireRefusal(t, cfg)
	}
	for _, passPath := range []string{"", filepath.Join(dir, "missing-"+canary), testFile(t, "empty-"+canary, "")} {
		cfg := base
		cfg.PasswordFile = passPath
		requireRefusal(t, cfg)
	}
}
