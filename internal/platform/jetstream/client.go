// Package jetstream configures TLS-verified NATS JetStream clients, bounded
// publishing, and validated durable pull consumer bindings.
package jetstream

import (
	"context"
	"errors"
	"net"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/runtime/strict"
)

// Config configures a mutually authenticated TLS JetStream client.
// URL must specify a single tls:// address with an explicit nonzero port.
// Address validation lowercases the host and strips leading zeros from the port.
// CAFile, CertFile, and KeyFile must be regular files, and InboxPrefix must
// match ^_INBOX\.[a-zA-Z0-9_-]+$.
type Config struct {
	URL         string `json:"URL" yaml:"URL"`
	CAFile      string `json:"CAFile" yaml:"CAFile"`
	CertFile    string `json:"CertFile" yaml:"CertFile"`
	KeyFile     string `json:"KeyFile" yaml:"KeyFile"`
	InboxPrefix string `json:"InboxPrefix" yaml:"InboxPrefix"`
}

// Client owns a connected NATS connection and JetStream context.
// Call Drain during graceful shutdown to flush in-flight operations.
type Client struct {
	Conn *nats.Conn
	JS   js.JetStream

	closed   chan struct{}
	draining atomic.Bool
	failed   atomic.Bool
}

const openTimeout = 3 * time.Second

var (
	ErrConfig      = errors.New("jetstream_config")
	ErrUnavailable = errors.New("jetstream_unavailable")
	ErrDrain       = errors.New("jetstream_drain")
	inbox          = regexp.MustCompile(`^_INBOX\.[a-zA-Z0-9_-]+$`)
)

func Open(parent context.Context, cfg Config) (*Client, error) {
	return openWithDialer(parent, cfg, &net.Dialer{}, openTimeout)
}

func openWithDialer(parent context.Context, cfg Config, tcp *net.Dialer, timeout time.Duration) (*Client, error) {
	if err := parent.Err(); err != nil {
		return nil, err
	}
	if !cfg.valid() {
		return nil, ErrConfig
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	flushCtx, cancelFlush := context.WithCancel(ctx)
	defer cancelFlush()
	dialer := newStartupDialer(ctx, tcp)
	defer dialer.disarmConnect()
	client := &Client{closed: make(chan struct{})}
	nc, err := nats.Connect(cfg.URL,
		nats.RootCAs(cfg.CAFile), nats.ClientCert(cfg.CertFile, cfg.KeyFile),
		nats.CustomInboxPrefix(cfg.InboxPrefix), nats.IgnoreDiscoveredServers(),
		nats.SkipHostLookup(), nats.SetCustomDialer(dialer),
		nats.Timeout(timeout), nats.MaxReconnects(-1),
		nats.ReconnectBufSize(-1), nats.DrainTimeout(timeout),
		nats.DisconnectErrHandler(func(*nats.Conn, error) { cancelFlush() }),
		nats.ClosedHandler(func(*nats.Conn) { close(client.closed) }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if client.draining.Load() || errors.Is(err, nats.ErrPermissionViolation) {
				client.failed.Store(true)
			}
		}),
	)
	if err != nil {
		return nil, openError(parent, ctx, err)
	}
	fail := func(err error) (*Client, error) {
		nc.Close()
		<-client.closed
		return nil, err
	}
	if flushCtx.Err() != nil || !nc.IsConnected() {
		return fail(openError(parent, ctx, ErrUnavailable))
	}
	sub, err := nc.SubscribeSync(nc.NewInbox())
	if err != nil || nc.FlushWithContext(flushCtx) != nil || nc.LastError() != nil || !nc.IsConnected() || sub.Unsubscribe() != nil {
		return fail(openError(parent, ctx, ErrUnavailable))
	}
	client.Conn = nc
	client.JS, err = js.New(nc)
	nc.SetDisconnectErrHandler(nil)
	if err != nil || !nc.IsConnected() {
		return fail(openError(parent, ctx, ErrUnavailable))
	}
	dialer.disarmConnect()
	if err := openError(parent, flushCtx, nil); err != nil {
		return fail(err)
	}
	dialer.enableReconnect()
	return client, nil
}

func openError(parent, startup context.Context, cause error) error {
	if cause == nil {
		cause = startup.Err()
	}
	if err := parent.Err(); err != nil {
		return err
	}
	deadline, _ := startup.Deadline()
	if !time.Now().Before(deadline) {
		if caller, ok := parent.Deadline(); ok && caller.Equal(deadline) &&
			(cause == nil || errors.Is(cause, os.ErrDeadlineExceeded) || errors.Is(cause, context.DeadlineExceeded)) {
			return context.DeadlineExceeded
		}
		return ErrUnavailable
	}
	if cause != nil {
		return ErrUnavailable
	}
	return nil
}

// startupDialer adapts nats.CustomDialer (whose Dial method takes no context)
// so initial connect respects Open's startup context and closes any in-flight
// socket on cancellation, then switches to bounded background dials once
// Open succeeds and enables reconnects.
type startupDialer struct {
	mu        sync.Mutex
	reconnect bool
	dial      func(network, address string) (net.Conn, error)
	stop      func()
}

func newStartupDialer(ctx context.Context, tcp *net.Dialer) *startupDialer {
	d := &startupDialer{}
	d.dial = func(network, address string) (net.Conn, error) {
		conn, err := tcp.DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		done := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			defer close(done)
			_ = conn.Close()
		})
		stopFn := func() {
			if !stop() {
				<-done
			}
		}
		d.mu.Lock()
		d.stop = stopFn
		d.mu.Unlock()
		return conn, nil
	}
	return d
}

func (d *startupDialer) Dial(network, address string) (net.Conn, error) {
	d.mu.Lock()
	dial, reconnect := d.dial, d.reconnect
	d.dial = nil
	d.mu.Unlock()
	if reconnect {
		dialer := net.Dialer{Timeout: openTimeout}
		return dialer.DialContext(context.Background(), network, address)
	}
	if dial == nil {
		return nil, ErrUnavailable
	}
	return dial(network, address)
}

func (d *startupDialer) disarmConnect() {
	d.mu.Lock()
	stop := d.stop
	d.stop = nil
	d.mu.Unlock()
	if stop != nil {
		stop()
	}
}

func (d *startupDialer) enableReconnect() {
	d.mu.Lock()
	d.reconnect = true
	d.mu.Unlock()
}

func (cfg Config) valid() bool {
	u, err := url.Parse(cfg.URL)
	if err != nil || u.Scheme != "tls" || cfg.URL != "tls://"+u.Host || !inbox.MatchString(cfg.InboxPrefix) {
		return false
	}
	port := u.Port()
	hostPrefix, ok := strict.LowerASCII(strings.TrimSuffix(u.Host, port))
	if !ok {
		return false
	}
	target := hostPrefix + strings.TrimLeft(port, "0")
	if _, _, err := endpoint.Target(target); err != nil {
		return false
	}
	for _, path := range []string{cfg.CAFile, cfg.CertFile, cfg.KeyFile} {
		if info, err := os.Stat(path); err != nil || !info.Mode().IsRegular() {
			return false
		}
	}
	return true
}

func (c *Client) Drain(ctx context.Context) error {
	if c == nil || c.Conn == nil || c.closed == nil {
		return ErrDrain
	}
	c.draining.Store(true)
	if err := c.Conn.Drain(); err != nil {
		c.Conn.Close()
		return ErrDrain
	}
	select {
	case <-ctx.Done():
		c.Conn.Close()
		return ctx.Err()
	case <-c.closed:
		if c.failed.Load() {
			return ErrDrain
		}
		return nil
	}
}

// DrainAfterRun gives Drain one second independently of ctx cancellation.
// It returns runErr unchanged on success and joins ErrDrain to it on failure.
func (c *Client) DrainAfterRun(ctx context.Context, runErr error) error {
	drain, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	if c.Drain(drain) != nil {
		return errors.Join(runErr, ErrDrain)
	}
	return runErr
}
