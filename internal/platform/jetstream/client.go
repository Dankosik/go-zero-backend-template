package jetstream

import (
	"context"
	"errors"
	"net"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
)

type Config struct {
	URL         string `json:"URL" yaml:"URL"`
	CAFile      string `json:"CAFile" yaml:"CAFile"`
	CertFile    string `json:"CertFile" yaml:"CertFile"`
	KeyFile     string `json:"KeyFile" yaml:"KeyFile"`
	InboxPrefix string `json:"InboxPrefix" yaml:"InboxPrefix"`
}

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
	if err := parent.Err(); err != nil {
		return nil, err
	}
	if !cfg.valid() {
		return nil, ErrConfig
	}
	ctx, cancel := context.WithTimeout(parent, openTimeout)
	defer cancel()
	flushCtx, cancelFlush := context.WithCancel(ctx)
	defer cancelFlush()
	dialer := newStartupDialer(ctx)
	defer dialer.disarmConnect()
	client := &Client{closed: make(chan struct{})}
	nc, err := nats.Connect(cfg.URL,
		nats.RootCAs(cfg.CAFile), nats.ClientCert(cfg.CertFile, cfg.KeyFile),
		nats.CustomInboxPrefix(cfg.InboxPrefix), nats.IgnoreDiscoveredServers(),
		nats.SkipHostLookup(), nats.SetCustomDialer(dialer),
		nats.Timeout(openTimeout), nats.MaxReconnects(-1),
		nats.ReconnectBufSize(-1), nats.DrainTimeout(openTimeout),
		nats.DisconnectErrHandler(func(*nats.Conn, error) { cancelFlush() }),
		nats.ClosedHandler(func(*nats.Conn) { close(client.closed) }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if client.draining.Load() || errors.Is(err, nats.ErrPermissionViolation) {
				client.failed.Store(true)
			}
		}),
	)
	dialer.disarmConnect()
	if err != nil {
		return nil, openError(parent)
	}
	fail := func() (*Client, error) {
		nc.Close()
		<-client.closed
		return nil, openError(parent)
	}
	if ctx.Err() != nil || flushCtx.Err() != nil || !nc.IsConnected() {
		return fail()
	}
	sub, err := nc.SubscribeSync(nc.NewInbox())
	if err != nil || nc.FlushWithContext(flushCtx) != nil || nc.LastError() != nil || !nc.IsConnected() || sub.Unsubscribe() != nil {
		return fail()
	}
	client.Conn = nc
	client.JS, err = js.New(nc)
	if err != nil || parent.Err() != nil {
		return fail()
	}
	dialer.enableReconnect()
	nc.SetDisconnectErrHandler(nil)
	return client, nil
}

func openError(parent context.Context) error {
	if err := parent.Err(); err != nil {
		return err
	}
	return ErrUnavailable
}

type startupDialer struct {
	mu            sync.Mutex
	reconnect     bool
	dialed        bool
	dial          func(network, address string) (net.Conn, error)
	watch         func(func()) func() bool
	conn          net.Conn
	stopInterrupt func() bool
	interruptDone chan struct{}
}

func newStartupDialer(ctx context.Context) *startupDialer {
	return &startupDialer{
		dial: func(network, address string) (net.Conn, error) {
			var d net.Dialer
			conn, err := d.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			if err := ctx.Err(); err != nil {
				_ = conn.Close()
				return nil, err
			}
			return conn, nil
		},
		watch: func(fn func()) func() bool {
			return context.AfterFunc(ctx, fn)
		},
	}
}

func (d *startupDialer) Dial(network, address string) (net.Conn, error) {
	d.mu.Lock()
	if d.reconnect {
		d.mu.Unlock()
		dialer := net.Dialer{Timeout: openTimeout}
		return dialer.DialContext(context.Background(), network, address)
	}
	if d.dialed {
		d.mu.Unlock()
		return nil, ErrUnavailable
	}
	d.dialed = true
	dial := d.dial
	watch := d.watch
	d.mu.Unlock()

	conn, err := dial(network, address)
	if err != nil {
		return nil, err
	}
	done := make(chan struct{})
	d.mu.Lock()
	d.conn = conn
	d.interruptDone = done
	d.mu.Unlock()
	stop := watch(func() {
		defer close(done)
		d.closeStartupConn()
	})
	d.mu.Lock()
	d.stopInterrupt = stop
	d.mu.Unlock()
	return conn, nil
}

func (d *startupDialer) closeStartupConn() {
	d.mu.Lock()
	conn := d.conn
	d.conn = nil
	d.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

func (d *startupDialer) disarmConnect() {
	d.mu.Lock()
	stop := d.stopInterrupt
	done := d.interruptDone
	d.stopInterrupt = nil
	d.interruptDone = nil
	d.conn = nil
	d.dial = nil
	d.watch = nil
	d.dialed = true
	d.mu.Unlock()
	if stop != nil && !stop() {
		<-done
	}
}

func (d *startupDialer) enableReconnect() {
	d.mu.Lock()
	d.reconnect = true
	d.mu.Unlock()
}

func (cfg Config) valid() bool {
	u, err := url.Parse(cfg.URL)
	if err != nil || u.Scheme != "tls" || u.Hostname() == "" || cfg.URL != "tls://"+u.Host ||
		strings.Contains(cfg.URL, ",") || !inbox.MatchString(cfg.InboxPrefix) {
		return false
	}
	port, err := strconv.ParseUint(u.Port(), 10, 16)
	if err != nil || port == 0 {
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
