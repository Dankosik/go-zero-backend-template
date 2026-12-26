// Package browser provides a lean in-process OIDC BFF for browser sessions backed by
// PostgreSQL, AEAD-sealed PKCE cookies, and Fetch Metadata/Origin cross-origin protection.
package browser

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/endpoint"
	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"
)

const defaultTokenTimeout = 5 * time.Second

// ErrForbidden reports that the account callback or required product scope denied access.
var ErrForbidden = errors.New("account or scope denied")

// AccountQuery identifies an OIDC subject during login provisioning or active session checks.
type AccountQuery struct {
	Issuer    string
	Subject   string
	Provision bool
}

// Accounts maps an OIDC subject to a product account UUID.
// Returning ErrForbidden or uuid.Nil() denies the request with HTTP 403;
// any other non-nil error fails closed with HTTP 503 (or respects context cancellation).
type Accounts func(ctx context.Context, q AccountQuery) (uuid.UUID, error)

// Config configures the browser BFF Server.
//
// Audience and Scope are coupled: leave both empty for OIDC-only login, or set both
// to require and verify a product-scoped access token during login callback.
// At least one 32-byte encryption key is required.
// CookieKey seals new cookies when set. Otherwise the first CookieKeys entry seals
// new cookies. All configured keys can open existing cookies.
// Zero TokenTimeout defaults to 5s. Nil Now defaults to time.Now.
type Config struct {
	Origin       string
	ClientID     string
	Audience     string
	ClientSecret string
	Scope        string
	CookieKey    []byte
	CookieKeys   [][]byte
	Now          func() time.Time
	IdleTTL      time.Duration
	AbsoluteTTL  time.Duration
	AttemptTTL   time.Duration
	TokenTimeout time.Duration
}

// LogValue redacts Config to protect client secrets and cookie encryption keys in logs.
func (Config) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Server handles OIDC browser login, sessions, CSRF protection, and logout routes.
// Its zero value fails closed with HTTP 503.
type Server struct {
	cfg          Config
	trust        *identity.Trust
	pool         *pgxpool.Pool
	accounts     Accounts
	clientSecret string
	aeads        []cipher.AEAD
	aad          []byte
	client       *http.Client
}

func (Server) String() string        { return "[redacted]" }
func (Server) GoString() string      { return "browser.Server{[redacted]}" }
func (*Server) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// New validates cfg and constructs a browser BFF Server bound to trust and pool.
//
// Handlers check the provider's endpoints at request time. Login requires a discovered
// authorization URL and the callback requires a discovered token URL. An explicit JWKS
// URL supplies verification keys only. Local logout is independent of discovery. SSO
// logout redirects to / when endpoint lookup succeeds without an end-session URL.
func New(cfg Config, trust *identity.Trust, pool *pgxpool.Pool, accounts Accounts) (*Server, error) {
	switch {
	case trust == nil || trust.Issuer() == "":
		return nil, fmt.Errorf("browser auth requires trust with an issuer: %w", identity.ErrConfig)
	case pool == nil:
		return nil, fmt.Errorf("browser auth requires a PostgreSQL pool: %w", identity.ErrConfig)
	case accounts == nil:
		return nil, fmt.Errorf("browser auth requires an account resolver: %w", identity.ErrConfig)
	case !identity.ValidStrictName(cfg.ClientID):
		return nil, fmt.Errorf("browser auth requires a non-empty ClientID without whitespace or control characters: %w", identity.ErrConfig)
	case !validOrigin(cfg.Origin):
		return nil, fmt.Errorf("browser auth requires a canonical HTTPS Origin: %w", identity.ErrConfig)
	case strings.TrimSpace(cfg.ClientSecret) == "":
		return nil, fmt.Errorf("browser auth requires a non-blank ClientSecret: %w", identity.ErrConfig)
	}
	if cfg.Audience != "" || cfg.Scope != "" {
		if err := (identity.Profile{ClientID: cfg.ClientID, Audience: cfg.Audience}).Validate(); err != nil {
			return nil, fmt.Errorf("browser auth requires a canonical product Audience: %w", identity.ErrConfig)
		}
		if !identity.ValidScope(cfg.Scope) || cfg.Scope == "offline_access" || cfg.Scope == "openid" {
			return nil, fmt.Errorf("browser auth requires one product scope other than openid or offline_access: %w", identity.ErrConfig)
		}
	}
	switch {
	case cfg.AttemptTTL <= 0:
		return nil, fmt.Errorf("browser auth requires positive AttemptTTL: %w", identity.ErrConfig)
	case cfg.IdleTTL <= 0:
		return nil, fmt.Errorf("browser auth requires positive IdleTTL: %w", identity.ErrConfig)
	case cfg.AbsoluteTTL < cfg.IdleTTL:
		return nil, fmt.Errorf("browser auth requires AbsoluteTTL >= IdleTTL: %w", identity.ErrConfig)
	case cfg.TokenTimeout < 0:
		return nil, fmt.Errorf("browser auth requires non-negative TokenTimeout: %w", identity.ErrConfig)
	}
	if cfg.TokenTimeout == 0 {
		cfg.TokenTimeout = defaultTokenTimeout
	}
	aeads, err := buildAEADs(cfg.CookieKey, cfg.CookieKeys)
	if err != nil {
		return nil, err
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	secret := cfg.ClientSecret
	cfg.ClientSecret, cfg.CookieKey, cfg.CookieKeys = "", nil, nil
	return &Server{
		cfg: cfg, trust: trust, pool: pool, accounts: accounts,
		clientSecret: secret, aeads: aeads, client: trust.Client(0),
		aad: []byte(trust.Issuer() + "\x00" + cfg.ClientID + "\x00" + cfg.Origin),
	}, nil
}

func buildAEADs(primary []byte, extras [][]byte) ([]cipher.AEAD, error) {
	keys := make([][]byte, 0, len(extras)+1)
	if len(primary) > 0 {
		keys = append(keys, primary)
	}
	keys = append(keys, extras...)
	if len(keys) == 0 {
		return nil, fmt.Errorf("browser auth requires at least one 32-byte cookie key: %w", identity.ErrConfig)
	}
	aeads := make([]cipher.AEAD, 0, len(keys))
	for _, key := range keys {
		if len(key) != 32 {
			return nil, fmt.Errorf("browser cookie key must be 32 bytes: %w", identity.ErrConfig)
		}
		block, err := aes.NewCipher(key)
		if err != nil {
			return nil, fmt.Errorf("initialize browser cookie cipher: %w", identity.ErrConfig)
		}
		aead, err := cipher.NewGCMWithRandomNonce(block)
		if err != nil {
			return nil, fmt.Errorf("initialize browser cookie AEAD: %w", identity.ErrConfig)
		}
		aeads = append(aeads, aead)
	}
	return aeads, nil
}

func validOrigin(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		raw != "https://"+u.Host || strings.ToLower(u.Host) != u.Host ||
		strings.HasSuffix(raw, ":") || strings.ContainsAny(raw, "*%") || !endpoint.URLHost(u) {
		return false
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		return err == nil && n > 0 && strconv.FormatUint(n, 10) == port
	}
	return true
}

func record(ctx context.Context, action, outcome string) {
	slog.InfoContext(ctx, "browser authentication", slog.String("action", action), slog.String("outcome", outcome))
	trace.SpanFromContext(ctx).AddEvent("browser authentication", trace.WithAttributes(
		attribute.String("action", action), attribute.String("outcome", outcome)))
}

func isCanceled(ctx context.Context, err error) bool {
	return ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded))
}

func dbErr(ctx context.Context) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return identity.ErrUnavailable
}

func reject(w http.ResponseWriter, r *http.Request, action string, code int) {
	web.CloseUnread(w, r)
	switch code {
	case http.StatusServiceUnavailable:
		record(r.Context(), action, "unavailable")
		web.DependencyUnavailable(w)
	case http.StatusRequestTimeout:
		record(r.Context(), action, "timeout")
		web.Problem(w, code)
	default:
		record(r.Context(), action, "denied")
		web.Problem(w, code)
	}
}
