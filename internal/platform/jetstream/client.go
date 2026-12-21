package jetstream

import (
	"context"
	"errors"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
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

var (
	ErrConfig      = errors.New("jetstream_config")
	ErrUnavailable = errors.New("jetstream_unavailable")
	ErrDrain       = errors.New("jetstream_drain")
	inbox          = regexp.MustCompile(`^_INBOX\.[a-zA-Z0-9_-]+$`)
)

func Open(ctx context.Context, cfg Config) (*Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !cfg.valid() {
		return nil, ErrConfig
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	client := &Client{closed: make(chan struct{})}
	nc, err := nats.Connect(cfg.URL,
		nats.RootCAs(cfg.CAFile), nats.ClientCert(cfg.CertFile, cfg.KeyFile),
		nats.CustomInboxPrefix(cfg.InboxPrefix), nats.IgnoreDiscoveredServers(),
		nats.Timeout(time.Until(deadline)), nats.MaxReconnects(-1),
		nats.ReconnectBufSize(-1), nats.DrainTimeout(3*time.Second),
		nats.ClosedHandler(func(*nats.Conn) { close(client.closed) }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if client.draining.Load() || errors.Is(err, nats.ErrPermissionViolation) {
				client.failed.Store(true)
			}
		}),
	)
	if err != nil {
		return nil, ErrUnavailable
	}
	sub, err := nc.SubscribeSync(nc.NewInbox())
	if err != nil || nc.FlushWithContext(ctx) != nil || nc.LastError() != nil || sub.Unsubscribe() != nil {
		nc.Close()
		return nil, ErrUnavailable
	}
	client.Conn = nc
	client.JS, err = js.New(nc)
	if err != nil {
		nc.Close()
		return nil, ErrUnavailable
	}
	return client, nil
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
