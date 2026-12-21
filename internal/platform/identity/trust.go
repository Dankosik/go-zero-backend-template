package identity

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MicahParks/keyfunc/v3"
)

var (
	ErrUnavailable    = errors.New("identity keys unavailable")
	ErrRefreshLimited = fmt.Errorf("%w: refresh limited", ErrUnavailable)
	ErrInvalid        = errors.New("invalid identity token")
	ErrExpired        = fmt.Errorf("%w: expired", ErrInvalid)
)

type Config struct {
	Issuer          string
	Roots           *x509.CertPool
	MaxAge          time.Duration
	RefreshInterval time.Duration
	Timeout         time.Duration
	MaxBytes        int64
	Now             func() time.Time
}

type Trust struct {
	cfg    Config
	client http.Client
	ctx    context.Context
	cancel context.CancelFunc

	mu          sync.Mutex
	pending     chan struct{}
	keys        keyfunc.Keyfunc
	validUntil  time.Time
	nextAttempt time.Time
	failed      bool
}

func NewTrust(cfg Config) (*Trust, error) {
	if !validIssuer(cfg.Issuer) || cfg.Roots == nil || cfg.Roots.Equal(x509.NewCertPool()) {
		return nil, errors.New("a trusted HTTPS realm is required")
	}
	if cfg.RefreshInterval <= 0 || cfg.MaxAge < cfg.RefreshInterval || cfg.Timeout <= 0 || cfg.MaxBytes <= 0 {
		return nil, errors.New("invalid identity key limits")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	client := http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: cfg.Roots.Clone(), MinVersion: tls.VersionTLS13},
			IdleConnTimeout: 90 * time.Second,
		},
		Timeout:       cfg.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Trust{cfg: cfg, client: client, ctx: ctx, cancel: cancel}, nil
}

func validIssuer(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.String() != raw ||
		strings.HasSuffix(u.Host, ":") || strings.ContainsAny(raw, "?#%*;") || path.Clean(u.Path) != u.Path {
		return false
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return false
		}
	}
	return path.Base(path.Dir(u.Path)) == "realms"
}

type closedTransport struct{}

func (closedTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, ErrUnavailable
}

type pinnedTransport struct{ base *http.Transport }

func (p pinnedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return p.base.RoundTrip(r)
}

func (t *Trust) Issuer() string {
	if t == nil {
		return ""
	}
	return t.cfg.Issuer
}

func (t *Trust) Client() *http.Client {
	if t == nil || t.ctx == nil || t.client.Transport == nil {
		return &http.Client{
			Transport:     closedTransport{},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	client := t.client
	if tr, ok := client.Transport.(*http.Transport); ok {
		client.Transport = pinnedTransport{base: tr}
	}
	return &client
}

func (t *Trust) Close() {
	if t == nil || t.cancel == nil {
		return
	}
	t.cancel()
	t.mu.Lock()
	pending := t.pending
	t.mu.Unlock()
	if pending != nil {
		<-pending
	}
	t.client.CloseIdleConnections()
}

func (t *Trust) Ready(ctx context.Context) error {
	keys, refreshErr := t.snapshot(ctx)
	if keys != nil {
		return nil
	}
	return refreshErr
}

func (t *Trust) snapshot(ctx context.Context) (keyfunc.Keyfunc, error) {
	if t == nil {
		return nil, ErrUnavailable
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ctx == nil || t.ctx.Err() != nil || ctx.Err() != nil {
		return nil, ErrUnavailable
	}
	if t.pending == nil && !t.cfg.Now().Before(t.nextAttempt) {
		t.pending = make(chan struct{})
		go t.refresh()
	}
	pending := t.pending
	if pending != nil {
		t.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-pending:
		}
		t.mu.Lock()
	}
	if t.ctx.Err() != nil || ctx.Err() != nil {
		return nil, ErrUnavailable
	}
	keys := t.keys
	if !t.cfg.Now().Before(t.validUntil) {
		keys = nil
	}
	if pending == nil && t.failed {
		return keys, ErrRefreshLimited
	}
	if t.failed || keys == nil {
		return keys, ErrUnavailable
	}
	return keys, nil
}

func (t *Trust) refresh() {
	keys, err := t.fetch()
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.cfg.Now()
	t.nextAttempt = now.Add(t.cfg.RefreshInterval)
	t.failed = err != nil
	if err == nil {
		t.keys = keys
		t.validUntil = now.Add(t.cfg.MaxAge)
	}
	close(t.pending)
	t.pending = nil
}
