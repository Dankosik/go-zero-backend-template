package identity

import (
	"context"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/tlsroots"
)

const (
	defaultTrustTimeout        = time.Second
	defaultTrustMaxBytes int64 = 64 << 10
	defaultTrustRefresh        = time.Minute
	defaultTrustMaxAge         = time.Hour
)

var (
	ErrConfig         = errors.New("identity_config")
	ErrUnavailable    = errors.New("identity dependency unavailable")
	ErrRefreshLimited = fmt.Errorf("refresh limited: %w", ErrUnavailable)
	ErrInvalid        = errors.New("invalid identity token")
	ErrExpired        = fmt.Errorf("expired: %w", ErrInvalid)
)

type TrustSource struct {
	Issuer string `json:"Issuer" yaml:"Issuer"`
	CAFile string `json:"CAFile" yaml:"CAFile"`
}

func (s TrustSource) Validate() error {
	if !validIssuer(s.Issuer) {
		return fmt.Errorf("identity issuer must be a canonical HTTPS realm URL: %w", ErrConfig)
	}
	caFile := strings.TrimSpace(s.CAFile)
	if caFile == "" || caFile == "system" {
		return fmt.Errorf("identity CA file is required: %w", ErrConfig)
	}
	return nil
}

func OpenTrust(src TrustSource) (*Trust, error) {
	if err := src.Validate(); err != nil {
		return nil, err
	}
	roots, err := tlsroots.LoadFile(src.CAFile)
	if err != nil {
		return nil, fmt.Errorf("load identity CA file: %w", ErrConfig)
	}
	return NewTrust(Config{
		Issuer:          src.Issuer,
		Roots:           roots,
		Timeout:         defaultTrustTimeout,
		MaxBytes:        defaultTrustMaxBytes,
		RefreshInterval: defaultTrustRefresh,
		MaxAge:          defaultTrustMaxAge,
	})
}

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
	cfg       Config
	transport *http.Transport
	client    http.Client
	parser    *jwt.Parser
	ctx       context.Context //nolint:containedctx // Trust lifecycle context canceled on Close
	cancel    context.CancelFunc

	mu          sync.Mutex
	pending     chan struct{}
	keys        map[string]*rsa.PublicKey
	validUntil  time.Time
	nextAttempt time.Time
	failed      bool
}

type keySnapshot struct {
	keys       map[string]*rsa.PublicKey
	refreshErr error
}

func NewTrust(cfg Config) (*Trust, error) {
	if !validIssuer(cfg.Issuer) {
		return nil, fmt.Errorf("identity issuer must be a canonical HTTPS realm URL: %w", ErrConfig)
	}
	if cfg.Roots == nil || cfg.Roots.Equal(x509.NewCertPool()) {
		return nil, fmt.Errorf("identity trust requires non-empty certificate roots: %w", ErrConfig)
	}
	if cfg.RefreshInterval <= 0 {
		return nil, fmt.Errorf("identity refresh interval must be positive: %w", ErrConfig)
	}
	if cfg.MaxAge < cfg.RefreshInterval {
		return nil, fmt.Errorf("identity max age must be at least the refresh interval: %w", ErrConfig)
	}
	if cfg.Timeout <= 0 {
		return nil, fmt.Errorf("identity timeout must be positive: %w", ErrConfig)
	}
	if cfg.MaxBytes <= 0 {
		return nil, fmt.Errorf("identity max bytes must be positive: %w", ErrConfig)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: cfg.Roots.Clone(), MinVersion: tls.VersionTLS13},
		IdleConnTimeout: 90 * time.Second,
	}
	client := http.Client{
		Transport:     transport,
		Timeout:       cfg.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{"RS256"}),
		jwt.WithStrictDecoding(),
		jwt.WithoutClaimsValidation(),
	)
	ctx, cancel := context.WithCancel(context.Background())
	return &Trust{cfg: cfg, transport: transport, client: client, parser: parser, ctx: ctx, cancel: cancel}, nil
}

func validIssuer(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.String() != raw ||
		strings.HasSuffix(u.Host, ":") || strings.ContainsAny(raw, "?#%*;") || path.Clean(u.Path) != u.Path ||
		!validIssuerHost(u) {
		return false
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 || port[0] == '0' {
			return false
		}
	}
	return path.Base(path.Dir(u.Path)) == "realms"
}

func validIssuerHost(u *url.URL) bool {
	host := u.Hostname()
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.String() == host && ip.Zone() == "" && !ip.IsUnspecified() && !ip.Is4In6() && !ip.IsMulticast() &&
			ip.Is6() == strings.HasPrefix(u.Host, "[")
	}
	return !strings.HasPrefix(u.Host, "[") && endpoint.DNSName(host)
}

type closedTransport struct{}

func (closedTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, ErrUnavailable
}

type readOnlyTransport struct {
	ctx  context.Context //nolint:containedctx // Trust lifecycle context checked during RoundTrip
	base *http.Transport
}

func (t readOnlyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if t.ctx.Err() != nil {
		return nil, ErrUnavailable
	}
	resp, err := t.base.RoundTrip(r)
	if t.ctx.Err() != nil {
		if resp != nil {
			_ = resp.Body.Close()
		}
		t.base.CloseIdleConnections()
		return nil, ErrUnavailable
	}
	return resp, err
}

func (t *Trust) Issuer() string {
	if t == nil {
		return ""
	}
	return t.cfg.Issuer
}

func (t *Trust) Client() *http.Client {
	if t == nil || t.ctx == nil || t.ctx.Err() != nil {
		return &http.Client{
			Transport:     closedTransport{},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	client := t.client
	client.Transport = readOnlyTransport{ctx: t.ctx, base: t.transport}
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
	snap := t.snapshot(ctx)
	if snap.keys != nil {
		return nil
	}
	return snap.refreshErr
}

func (t *Trust) snapshot(ctx context.Context) keySnapshot {
	if t == nil {
		return keySnapshot{refreshErr: ErrUnavailable}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ctx == nil || t.ctx.Err() != nil {
		return keySnapshot{refreshErr: ErrUnavailable}
	}
	if err := ctx.Err(); err != nil {
		return keySnapshot{refreshErr: err}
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
	if t.ctx.Err() != nil {
		return keySnapshot{refreshErr: ErrUnavailable}
	}
	if err := ctx.Err(); err != nil {
		return keySnapshot{refreshErr: err}
	}
	keys := t.keys
	if !t.cfg.Now().Before(t.validUntil) {
		keys = nil
	}
	if pending == nil && t.failed {
		return keySnapshot{keys: keys, refreshErr: ErrRefreshLimited}
	}
	if t.failed || keys == nil {
		return keySnapshot{keys: keys, refreshErr: ErrUnavailable}
	}
	return keySnapshot{keys: keys}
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
