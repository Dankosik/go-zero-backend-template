package identity

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	jose "github.com/go-jose/go-jose/v4"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/tlsroots"
)

const (
	defaultTrustTimeout        = time.Second
	defaultTrustMaxBytes int64 = 64 << 10
	defaultTrustRefresh        = time.Minute
	defaultTrustMaxAge         = time.Hour
	defaultClockSkew           = 30 * time.Second
	maxClockSkew               = 2 * time.Minute
)

var (
	ErrConfig         = errors.New("identity_config")
	ErrUnavailable    = errors.New("identity dependency unavailable")
	ErrRefreshLimited = fmt.Errorf("refresh limited: %w", ErrUnavailable)
	ErrInvalid        = errors.New("invalid identity token")
	ErrExpired        = fmt.Errorf("expired: %w", ErrInvalid)
)

type TrustSource struct {
	Issuer          string   `json:"Issuer" yaml:"Issuer"`
	CAFile          string   `json:"CAFile" yaml:"CAFile"`
	JWKSURL         string   `json:"JWKSURL,omitempty" yaml:"JWKSURL,omitempty"`
	ClockSkewMillis int64    `json:"ClockSkewMillis,omitempty" yaml:"ClockSkewMillis,omitempty"`
	AllowedAlgs     []string `json:"AllowedAlgs,omitempty" yaml:"AllowedAlgs,omitempty"`
}

func (TrustSource) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (s TrustSource) Validate() error {
	if !validHTTPSURL(s.Issuer) {
		return fmt.Errorf("identity issuer must be a canonical HTTPS URL: %w", ErrConfig)
	}
	if s.CAFile == "" || strings.TrimSpace(s.CAFile) != s.CAFile {
		return fmt.Errorf("identity CA file is required: %w", ErrConfig)
	}
	if s.JWKSURL != "" && !validHTTPSURL(s.JWKSURL) {
		return fmt.Errorf("identity JWKS URL must be a canonical HTTPS URL: %w", ErrConfig)
	}
	if s.ClockSkewMillis < 0 || s.ClockSkewMillis > maxClockSkew.Milliseconds() {
		return fmt.Errorf("identity clock skew must be between 0 and %s: %w", maxClockSkew, ErrConfig)
	}
	if _, err := parseAllowedAlgs(s.AllowedAlgs); err != nil {
		return err
	}
	return nil
}

func OpenTrust(src TrustSource) (*Trust, error) {
	if err := src.Validate(); err != nil {
		return nil, err
	}
	roots, err := tlsroots.Load(src.CAFile)
	if err != nil {
		if src.CAFile == "system" {
			return nil, fmt.Errorf("load identity system trust store: %w", ErrConfig)
		}
		return nil, fmt.Errorf("load identity CA file: %s: %w", err.Error(), ErrConfig)
	}
	return NewTrust(Config{
		Issuer:          src.Issuer,
		Roots:           roots,
		JWKSURL:         src.JWKSURL,
		ClockSkew:       time.Duration(src.ClockSkewMillis) * time.Millisecond,
		AllowedAlgs:     src.AllowedAlgs,
		Timeout:         defaultTrustTimeout,
		MaxBytes:        defaultTrustMaxBytes,
		RefreshInterval: defaultTrustRefresh,
		MaxAge:          defaultTrustMaxAge,
	})
}

type Config struct {
	Issuer          string
	Roots           *x509.CertPool
	JWKSURL         string
	ClockSkew       time.Duration
	AllowedAlgs     []string
	MaxAge          time.Duration
	RefreshInterval time.Duration
	Timeout         time.Duration
	MaxBytes        int64
	Now             func() time.Time
}

type Trust struct {
	cfg            Config
	allowedAlgs    []jose.SignatureAlgorithm
	allowedAlgSet  map[string]bool
	allowedStrings []string
	transport      *http.Transport
	client         http.Client
	ctx            context.Context //nolint:containedctx // Trust lifecycle context canceled on Close
	cancel         context.CancelFunc

	mu              sync.Mutex
	discoverPending chan struct{}
	endpoints       *Endpoints
	discoverErr     error

	pending     chan struct{}
	keys        map[string]jose.JSONWebKey
	validUntil  time.Time
	nextAttempt time.Time
	failed      bool
}

func (*Trust) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type keySnapshot struct {
	keys       map[string]jose.JSONWebKey
	refreshErr error
}

func NewTrust(cfg Config) (*Trust, error) {
	if !validHTTPSURL(cfg.Issuer) {
		return nil, fmt.Errorf("identity issuer must be a canonical HTTPS URL: %w", ErrConfig)
	}
	if cfg.Roots == nil || cfg.Roots.Equal(x509.NewCertPool()) {
		return nil, fmt.Errorf("identity trust requires non-empty certificate roots: %w", ErrConfig)
	}
	if cfg.JWKSURL != "" && !validHTTPSURL(cfg.JWKSURL) {
		return nil, fmt.Errorf("identity JWKS URL must be a canonical HTTPS URL: %w", ErrConfig)
	}
	if cfg.ClockSkew < 0 || cfg.ClockSkew > maxClockSkew {
		return nil, fmt.Errorf("identity clock skew must be between 0 and %s: %w", maxClockSkew, ErrConfig)
	}
	if cfg.ClockSkew == 0 {
		cfg.ClockSkew = defaultClockSkew
	}
	algs, err := parseAllowedAlgs(cfg.AllowedAlgs)
	if err != nil {
		return nil, err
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
	algSet := make(map[string]bool, len(algs))
	algStrings := make([]string, len(algs))
	for i, alg := range algs {
		s := string(alg)
		algSet[s] = true
		algStrings[i] = s
	}
	cfg.AllowedAlgs = nil

	transport, client := newTrustClient(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	t := &Trust{
		cfg:            cfg,
		allowedAlgs:    algs,
		allowedAlgSet:  algSet,
		allowedStrings: algStrings,
		transport:      transport,
		client:         client,
		ctx:            ctx,
		cancel:         cancel,
	}
	if cfg.JWKSURL != "" {
		t.endpoints = &Endpoints{JWKSURL: cfg.JWKSURL}
	}
	return t, nil
}

func validHTTPSURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.String() != raw ||
		strings.HasSuffix(u.Host, ":") || strings.ContainsAny(raw, "?#%*;") || !endpoint.URLHost(u) {
		return false
	}
	if u.Path != "" && path.Clean(u.Path) != u.Path {
		return false
	}
	if port := u.Port(); port != "" {
		_, ok := endpoint.ParsePort(port)
		return ok
	}
	return true
}

func (t *Trust) Issuer() string {
	if t == nil {
		return ""
	}
	return t.cfg.Issuer
}

func (t *Trust) ClockSkew() time.Duration {
	if t == nil {
		return 0
	}
	return t.cfg.ClockSkew
}

func (t *Trust) Now() time.Time {
	if t == nil || t.cfg.Now == nil {
		return time.Now()
	}
	return t.cfg.Now()
}

func (t *Trust) Close() {
	if t == nil || t.cancel == nil {
		return
	}
	t.cancel()
	t.mu.Lock()
	pending := t.pending
	discoverPending := t.discoverPending
	t.mu.Unlock()
	if pending != nil {
		<-pending
	}
	if discoverPending != nil {
		<-discoverPending
	}
	t.client.CloseIdleConnections()
}

func (t *Trust) Ready(ctx context.Context) error {
	snap := t.snapshot(ctx)
	if len(snap.keys) > 0 {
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
		go t.refresh(context.WithoutCancel(ctx))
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
	if t.failed || len(keys) == 0 {
		return keySnapshot{keys: keys, refreshErr: ErrUnavailable}
	}
	return keySnapshot{keys: keys}
}

func (t *Trust) refresh(ctx context.Context) {
	keys, err := t.fetchKeys(ctx)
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
