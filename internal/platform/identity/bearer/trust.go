// Package identity validates OIDC/OAuth2 issuers and RFC 9068 Bearer access tokens.
package identity

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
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
		return nil, fmt.Errorf("load identity CA file: %w", ErrConfig)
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

// Endpoints holds the HTTPS OIDC/OAuth2 endpoints discovered from the issuer metadata.
type Endpoints struct {
	AuthURL         string
	TokenURL        string
	JWKSURL         string
	EndSessionURL   string
	RevocationURL   string
	AuthResponseISS bool
}

// Config configures a Trust verifier directly with parsed TLS roots and operational bounds.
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
	discovered      bool
	provider        *oidc.Provider
	endpoints       Endpoints
	discoverErr     error

	pending     chan struct{}
	keySet      *oidc.RemoteKeySet
	keyAlgs     map[string]string
	validUntil  time.Time
	nextAttempt time.Time
	failed      bool
}

// LogValue redacts Trust to avoid exposing internal client state in structured logs.
func (*Trust) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type keySnapshot struct {
	keySet     *oidc.RemoteKeySet
	keyAlgs    map[string]string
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
	cfg.AllowedAlgs = slices.Clone(algStrings)

	transport := &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: cfg.Roots.Clone(), MinVersion: tls.VersionTLS13},
		Proxy:           nil,
		IdleConnTimeout: 90 * time.Second,
	}
	client := http.Client{
		Transport:     transport,
		Timeout:       cfg.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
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
		t.discovered = true
		t.endpoints = Endpoints{JWKSURL: cfg.JWKSURL}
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

type closedTransport struct{}

func (closedTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, ErrUnavailable
}

type cancelBody struct {
	io.ReadCloser
	stop   func() bool
	cancel context.CancelFunc
}

func (b *cancelBody) Close() error {
	b.stop()
	err := b.ReadCloser.Close()
	b.cancel()
	return err
}

type readOnlyTransport struct {
	ctx      context.Context //nolint:containedctx // Trust lifecycle context checked during RoundTrip
	base     *http.Transport
	maxBytes int64
}

func (t readOnlyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if t.ctx.Err() != nil {
		return nil, ErrUnavailable
	}
	ctx, cancel := context.WithCancel(r.Context())
	stop := context.AfterFunc(t.ctx, cancel) //nolint:contextcheck // cancel in-flight request when Trust.Close cancels lifecycle context
	resp, err := t.base.RoundTrip(r.WithContext(ctx))
	if err != nil {
		stop()
		cancel()
		if t.ctx.Err() != nil {
			t.base.CloseIdleConnections()
			return nil, ErrUnavailable
		}
		return nil, err
	}
	if t.ctx.Err() != nil {
		stop()
		_ = resp.Body.Close()
		cancel()
		t.base.CloseIdleConnections()
		return nil, ErrUnavailable
	}
	body := io.ReadCloser(&cancelBody{ReadCloser: resp.Body, stop: stop, cancel: cancel})
	if t.maxBytes > 0 {
		if resp.ContentLength > t.maxBytes {
			_, _ = io.Copy(io.Discard, io.LimitReader(body, 4<<10))
			_ = body.Close()
			return nil, ErrUnavailable
		}
		body = &boundedBody{rc: body, remaining: t.maxBytes}
	}
	resp.Body = body
	return resp, nil
}

type boundedBody struct {
	rc        io.ReadCloser
	remaining int64
}

func (b *boundedBody) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if b.remaining <= 0 {
		var extra [1]byte
		n, err := b.rc.Read(extra[:])
		if n > 0 {
			return 0, ErrUnavailable
		}
		return 0, err
	}
	if int64(len(p)) > b.remaining {
		p = p[:b.remaining]
	}
	n, err := b.rc.Read(p)
	b.remaining -= int64(n)
	return n, err
}

func (b *boundedBody) Close() error { return b.rc.Close() }

func (t *Trust) boundedClient() *http.Client {
	client := t.client
	client.Transport = readOnlyTransport{ctx: t.ctx, base: t.transport, maxBytes: t.cfg.MaxBytes}
	return &client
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

// AllowedAlgs returns a copy of the configured asymmetric JWS signing algorithms.
func (t *Trust) AllowedAlgs() []string {
	if t == nil {
		return nil
	}
	return slices.Clone(t.allowedStrings)
}

// Now returns the current time from the configured clock.
func (t *Trust) Now() time.Time {
	if t == nil || t.cfg.Now == nil {
		return time.Now()
	}
	return t.cfg.Now()
}

// Client returns a hardened *http.Client using the frozen TLS roots, disabled redirects,
// and Trust lifecycle cancellation. Its Transport cannot be mutated by callers.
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

// Endpoints returns the discovered OIDC/OAuth2 endpoints, running OIDC discovery lazily on first call.
func (t *Trust) Endpoints(ctx context.Context) (Endpoints, error) {
	_, ep, err := t.ensureDiscovered(ctx)
	if err != nil {
		return Endpoints{}, err
	}
	return ep, nil
}

// Provider returns the discovered go-oidc Provider, running OIDC discovery lazily on first call.
func (t *Trust) Provider(ctx context.Context) (*oidc.Provider, error) {
	p, ep, err := t.ensureDiscovered(ctx)
	if err != nil {
		return nil, err
	}
	if p != nil {
		return p, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ctx.Err() != nil {
		return nil, ErrUnavailable
	}
	if t.provider == nil {
		t.provider = (&oidc.ProviderConfig{
			IssuerURL:  t.cfg.Issuer,
			JWKSURL:    ep.JWKSURL,
			Algorithms: t.allowedStrings,
		}).NewProvider(oidc.ClientContext(context.WithoutCancel(ctx), t.boundedClient()))
	}
	return t.provider, nil
}

func (t *Trust) ensureDiscovered(ctx context.Context) (*oidc.Provider, Endpoints, error) {
	if t == nil || t.ctx == nil {
		return nil, Endpoints{}, ErrUnavailable
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ctx.Err() != nil {
		return nil, Endpoints{}, ErrUnavailable
	}
	if t.discovered {
		return t.provider, t.endpoints, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, Endpoints{}, err
	}
	if t.discoverPending == nil {
		t.discoverPending = make(chan struct{})
		go t.runDiscovery(context.WithoutCancel(ctx))
	}
	pending := t.discoverPending
	t.mu.Unlock()
	select {
	case <-ctx.Done():
	case <-pending:
	}
	t.mu.Lock()
	if t.ctx.Err() != nil {
		return nil, Endpoints{}, ErrUnavailable
	}
	if err := ctx.Err(); err != nil {
		return nil, Endpoints{}, err
	}
	if t.discovered {
		return t.provider, t.endpoints, nil
	}
	return nil, Endpoints{}, t.discoverErr
}

func (t *Trust) runDiscovery(ctx context.Context) {
	provider, ep, err := t.fetchDiscovery(ctx)
	t.mu.Lock()
	defer t.mu.Unlock()
	if err == nil {
		t.provider = provider
		t.endpoints = ep
		t.discovered = true
		t.discoverErr = nil
	} else {
		t.discoverErr = ErrUnavailable
	}
	close(t.discoverPending)
	t.discoverPending = nil
}

func (t *Trust) fetchDiscovery(ctx context.Context) (*oidc.Provider, Endpoints, error) {
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, t.boundedClient()), t.cfg.Issuer)
	if err != nil {
		return nil, Endpoints{}, ErrUnavailable
	}
	var meta struct {
		JWKSURL         string `json:"jwks_uri"`
		EndSessionURL   string `json:"end_session_endpoint"`
		RevocationURL   string `json:"revocation_endpoint"`
		AuthResponseISS bool   `json:"authorization_response_iss_parameter_supported"`
	}
	if err := provider.Claims(&meta); err != nil {
		return nil, Endpoints{}, ErrUnavailable
	}
	ep := provider.Endpoint()
	endpoints := Endpoints{
		AuthURL:         ep.AuthURL,
		TokenURL:        ep.TokenURL,
		JWKSURL:         meta.JWKSURL,
		EndSessionURL:   meta.EndSessionURL,
		RevocationURL:   meta.RevocationURL,
		AuthResponseISS: meta.AuthResponseISS,
	}
	if !validHTTPSURL(endpoints.JWKSURL) {
		return nil, Endpoints{}, ErrUnavailable
	}
	for _, optional := range []string{endpoints.AuthURL, endpoints.TokenURL, endpoints.EndSessionURL, endpoints.RevocationURL} {
		if optional != "" && !validHTTPSURL(optional) {
			return nil, Endpoints{}, ErrUnavailable
		}
	}
	return provider, endpoints, nil
}

// Ready ensures OIDC discovery and JWKS keys are warm and within MaxAge.
func (t *Trust) Ready(ctx context.Context) error {
	snap := t.snapshot(ctx)
	if snap.keySet != nil {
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
	keySet := t.keySet
	keyAlgs := t.keyAlgs
	if !t.cfg.Now().Before(t.validUntil) {
		keySet = nil
		keyAlgs = nil
	}
	if pending == nil && t.failed {
		return keySnapshot{keySet: keySet, keyAlgs: keyAlgs, refreshErr: ErrRefreshLimited}
	}
	if t.failed || keySet == nil {
		return keySnapshot{keySet: keySet, keyAlgs: keyAlgs, refreshErr: ErrUnavailable}
	}
	return keySnapshot{keySet: keySet, keyAlgs: keyAlgs}
}

func (t *Trust) refresh(ctx context.Context) {
	keySet, keyAlgs, err := t.fetchKeySet(ctx)
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.cfg.Now()
	t.nextAttempt = now.Add(t.cfg.RefreshInterval)
	t.failed = err != nil
	if err == nil {
		t.keySet = keySet
		t.keyAlgs = keyAlgs
		t.validUntil = now.Add(t.cfg.MaxAge)
	}
	close(t.pending)
	t.pending = nil
}
