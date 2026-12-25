// Package browser provides a lean in-process OIDC BFF for browser sessions backed by
// PostgreSQL, AEAD-sealed PKCE cookies, and Fetch Metadata/Origin cross-origin protection.
package browser

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/oauth2"

	"example.com/backend/internal/platform/endpoint"
	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"
)

const (
	authCookie          = "__Host-authorization"
	defaultTokenTimeout = 5 * time.Second
)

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
// At least one 32-byte encryption key must be provided across CookieKey and CookieKeys;
// when CookieKey is set, it seals new cookies and CookieKeys are accepted for decryption
// during key rotation. Zero TokenTimeout defaults to 5s; nil Now defaults to time.Now.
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
func New(cfg Config, trust *identity.Trust, pool *pgxpool.Pool, accounts Accounts) (*Server, error) {
	if trust == nil || trust.Issuer() == "" || pool == nil || accounts == nil {
		return nil, fmt.Errorf("browser auth requires trust, pool, and account resolver: %w", identity.ErrConfig)
	}
	if !validName(cfg.ClientID) || !validOrigin(cfg.Origin) || strings.TrimSpace(cfg.ClientSecret) == "" {
		return nil, fmt.Errorf("browser auth requires valid client ID, canonical HTTPS origin, and client secret: %w", identity.ErrConfig)
	}
	if cfg.Audience != "" || cfg.Scope != "" {
		if err := (identity.Profile{ClientID: cfg.ClientID, Audience: cfg.Audience}).Validate(); err != nil {
			return nil, err
		}
		if !identity.ValidScope(cfg.Scope) || cfg.Scope == "offline_access" || cfg.Scope == "openid" {
			return nil, fmt.Errorf("browser auth requires one product scope other than openid or offline_access: %w", identity.ErrConfig)
		}
	}
	if cfg.AttemptTTL <= 0 || cfg.IdleTTL <= 0 || cfg.AbsoluteTTL < cfg.IdleTTL || cfg.TokenTimeout < 0 {
		return nil, fmt.Errorf("browser auth requires valid positive TTLs and non-negative token timeout: %w", identity.ErrConfig)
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

type authState struct {
	State        string `json:"s"`
	Verifier     string `json:"v,omitempty"`
	Nonce        string `json:"n,omitempty"`
	Origin       string `json:"o"`
	SigningOut   bool   `json:"out,omitempty"`
	ExpiresAt    int64  `json:"exp"`
	PreviousHash []byte `json:"prev,omitempty"`
}

func (s *Server) sealState(w http.ResponseWriter, st authState) error {
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	ct := s.aeads[0].Seal(nil, nil, raw, s.aad) //nolint:gosec // G407: NewGCMWithRandomNonce requires nil nonce and generates a random nonce per Seal
	maxAge := max(1, int(math.Ceil(s.cfg.AttemptTTL.Seconds())))
	http.SetCookie(w, &http.Cookie{
		Name: authCookie, Value: base64.RawURLEncoding.EncodeToString(ct),
		Path: "/", HttpOnly: true, Secure: true, SameSite: http.SameSiteLaxMode, MaxAge: maxAge,
	})
	return nil
}

func (s *Server) openState(r *http.Request, state string, signingOut bool) (authState, bool) {
	cookies := r.CookiesNamed(authCookie)
	if len(cookies) != 1 || cookies[0].Value == "" || state == "" {
		return authState{}, false
	}
	ct, err := base64.RawURLEncoding.DecodeString(cookies[0].Value)
	if err != nil {
		return authState{}, false
	}
	var plain []byte
	for _, aead := range s.aeads {
		if plain, err = aead.Open(nil, nil, ct, s.aad); err == nil {
			break
		}
	}
	var st authState
	if plain == nil || json.Unmarshal(plain, &st) != nil {
		return authState{}, false
	}
	if st.SigningOut != signingOut || st.Origin != s.cfg.Origin ||
		!s.cfg.Now().Before(time.Unix(0, st.ExpiresAt)) ||
		subtle.ConstantTimeCompare([]byte(state), []byte(st.State)) != 1 {
		return authState{}, false
	}
	return st, true
}

func (s *Server) checkCSRF(w http.ResponseWriter, r *http.Request, action string) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	}
	sfs, orig := r.Header.Values("Sec-Fetch-Site"), r.Header.Values("Origin")
	if len(sfs) > 1 || len(orig) > 1 || (len(sfs) == 0 && len(orig) == 0) ||
		(len(orig) == 1 && orig[0] != s.cfg.Origin) ||
		(len(sfs) == 1 && sfs[0] != "same-origin" && sfs[0] != "none") {
		reject(w, r, action, http.StatusForbidden)
		return false
	}
	return true
}

func (s *Server) oauthConfig(ep identity.Endpoints) oauth2.Config {
	scopes := []string{"openid"}
	if s.cfg.Scope != "" {
		scopes = append(scopes, s.cfg.Scope)
	}
	return oauth2.Config{
		ClientID:     s.cfg.ClientID,
		ClientSecret: s.clientSecret,
		RedirectURL:  s.cfg.Origin + callbackPath,
		Scopes:       scopes,
		Endpoint: oauth2.Endpoint{
			AuthURL:   ep.AuthURL,
			TokenURL:  ep.TokenURL,
			AuthStyle: oauth2.AuthStyleInHeader,
		},
	}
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

func validName(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool {
		return unicode.IsControl(r) || unicode.IsSpace(r)
	})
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
