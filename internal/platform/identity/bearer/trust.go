// Package identity validates OIDC/OAuth2 issuers and RFC 9068 Bearer access tokens.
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
	"strconv"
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
	// ErrConfig reports invalid issuer, CA, algorithm, or timing configuration.
	ErrConfig = errors.New("identity_config")
	// ErrUnavailable reports that discovery or JWKS verification cannot reach a healthy trust anchor.
	ErrUnavailable = errors.New("identity dependency unavailable")
	// ErrRefreshLimited reports that a JWKS refresh is throttled by RefreshInterval after a failure.
	ErrRefreshLimited = fmt.Errorf("refresh limited: %w", ErrUnavailable)
	// ErrInvalid reports a malformed, untrusted, or semantically invalid token.
	ErrInvalid = errors.New("invalid identity token")
	// ErrExpired reports a structurally valid token whose expiration time plus ClockSkew has elapsed.
	ErrExpired = fmt.Errorf("expired: %w", ErrInvalid)
)

// TrustSource configures an OIDC/OAuth2 trust anchor from external service configuration.
//
// CAFile names a regular file containing a PEM certificate bundle or is "system"
// to use the host certificate pool.
// When JWKSURL is set, Trust skips OIDC discovery and populates only JWKSURL in Endpoints.
// Browser login requires the discovered authorization URL. The callback and token exchange
// require the discovered token URL. Local logout works independently of discovery.
// SSO logout uses the discovered end-session URL when present.
// A zero ClockSkewMillis defaults to 30s; an empty AllowedAlgs enables all safe asymmetric
// algorithms (RS256/384/512, PS256/384/512, ES256/384/512, EdDSA).
type TrustSource struct {
	Issuer          string   `json:"Issuer" yaml:"Issuer"`
	CAFile          string   `json:"CAFile" yaml:"CAFile"`
	JWKSURL         string   `json:"JWKSURL,omitempty" yaml:"JWKSURL,omitempty"`
	ClockSkewMillis int64    `json:"ClockSkewMillis,omitempty" yaml:"ClockSkewMillis,omitempty"`
	AllowedAlgs     []string `json:"AllowedAlgs,omitempty" yaml:"AllowedAlgs,omitempty"`
}

// LogValue redacts TrustSource to avoid disclosing CA paths or issuer internals in structured logs.
func (TrustSource) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Validate checks TrustSource syntax and bounds without reading from disk or the network.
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

// OpenTrust validates src, loads roots via tlsroots.Load (supporting "system" and PEM files),
// and constructs a lazy, fail-closed Trust instance.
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

// Config configures a Trust verifier directly with parsed TLS roots and operational bounds.
//
// When JWKSURL is non-empty, OIDC discovery is disabled and only JWKSURL is populated in Endpoints.
// A zero ClockSkew defaults to 30s (leeway applied to exp, nbf, and iat).
// An empty AllowedAlgs enables all supported asymmetric algorithms (RS*, PS*, ES*, EdDSA).
// A nil Now defaults to time.Now.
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

// Trust manages OIDC discovery and bounded-lifetime JWKS signature verification for one issuer.
// Its zero value fails closed on every operation. Call Close when shutting down.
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

// LogValue redacts Trust to avoid exposing internal client state in structured logs.
func (*Trust) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type keySnapshot struct {
	keys       map[string]jose.JSONWebKey
	refreshErr error
}

// NewTrust validates cfg and returns a Trust instance that discovers endpoints and fetches JWKS lazily.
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
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 || port[0] == '0' {
			return false
		}
	}
	return true
}

// Issuer returns the configured canonical HTTPS issuer URL, or "" for a nil/zero Trust.
func (t *Trust) Issuer() string {
	if t == nil {
		return ""
	}
	return t.cfg.Issuer
}

// ClockSkew returns the configured leeway applied to exp, nbf, and iat claims.
func (t *Trust) ClockSkew() time.Duration {
	if t == nil {
		return 0
	}
	return t.cfg.ClockSkew
}

// Now returns the current time from the configured clock.
func (t *Trust) Now() time.Time {
	if t == nil || t.cfg.Now == nil {
		return time.Now()
	}
	return t.cfg.Now()
}

// Close cancels in-flight discovery and JWKS requests, waits for active refreshes to stop,
// and closes idle HTTP connections.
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

// Ready checks that Trust has usable JWKS keys within MaxAge. It can succeed
// after a failed refresh while cached keys remain valid. Callers must check
// Endpoints for the URLs required by their own operations.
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
