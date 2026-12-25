package browser

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"errors"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/oauth2"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/identity/bearer"
)

var ErrForbidden = errors.New("account or scope denied")

type AccountQuery struct {
	Issuer    string
	Subject   string
	Provision bool
}

type Accounts func(ctx context.Context, q AccountQuery) (uuid.UUID, error)

type Config struct {
	Origin         string
	ClientID       string
	Audience       string
	ClientSecret   string
	Scope          string
	ActiveKey      string
	Keys           map[string][]byte
	Now            func() time.Time
	IdleTTL        time.Duration
	AbsoluteTTL    time.Duration
	AttemptTTL     time.Duration
	RefreshBefore  time.Duration
	RefreshTimeout time.Duration
}

type Server struct {
	cfg        Config
	trust      *identity.Trust
	pool       *pgxpool.Pool
	accounts   Accounts
	oauth      oauth2.Config
	aeads      map[string]cipher.AEAD
	client     *http.Client
	revokeAuth string
}

func (Server) String() string   { return "[redacted]" }
func (Server) GoString() string { return "browser.Server{[redacted]}" }

func New(cfg Config, trust *identity.Trust, pool *pgxpool.Pool, accounts Accounts) (*Server, error) {
	if trust == nil || trust.Issuer() == "" {
		return nil, errors.New("browser auth requires an initialized issuer trust source")
	}
	if pool == nil {
		return nil, errors.New("browser auth requires a PostgreSQL pool")
	}
	if accounts == nil {
		return nil, errors.New("browser auth requires an account resolver")
	}
	profile := identity.Profile{ClientID: cfg.ClientID, Audience: cfg.Audience}
	if err := profile.Validate(); err != nil {
		return nil, err
	}
	if !validOrigin(cfg.Origin) {
		return nil, errors.New("browser auth requires a canonical HTTPS origin")
	}
	if strings.TrimSpace(cfg.ClientSecret) == "" {
		return nil, errors.New("browser auth requires a non-empty client secret")
	}
	if !identity.ValidScope(cfg.Scope) || cfg.Scope == "offline_access" || cfg.Scope == "openid" {
		return nil, errors.New("browser auth requires one product scope other than openid or offline_access")
	}
	if cfg.AttemptTTL <= 0 {
		return nil, errors.New("browser attempt TTL must be positive")
	}
	if cfg.IdleTTL <= 0 {
		return nil, errors.New("browser idle TTL must be positive")
	}
	if cfg.AbsoluteTTL < cfg.IdleTTL {
		return nil, errors.New("browser absolute TTL must be at least the idle TTL")
	}
	if cfg.RefreshTimeout <= 0 {
		return nil, errors.New("browser refresh timeout must be positive")
	}
	if cfg.RefreshBefore < 0 {
		return nil, errors.New("browser refresh lead time must not be negative")
	}
	if cfg.Keys[cfg.ActiveKey] == nil {
		return nil, errors.New("missing active session key")
	}
	aeads := make(map[string]cipher.AEAD, len(cfg.Keys))
	for version, key := range cfg.Keys {
		if strings.TrimSpace(version) == "" || len(key) != 32 {
			return nil, errors.New("expected a version and a 32-byte session key")
		}
		block, err := aes.NewCipher(key)
		if err != nil {
			return nil, err
		}
		aead, err := cipher.NewGCMWithRandomNonce(block)
		if err != nil {
			return nil, err
		}
		aeads[version] = aead
	}
	cfg.Keys = nil
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	client := trust.Client()
	client.Timeout = 0
	creds := url.QueryEscape(cfg.ClientID) + ":" + url.QueryEscape(cfg.ClientSecret)
	base := trust.Issuer() + "/protocol/openid-connect/"
	oauthCfg := oauth2.Config{
		ClientID: cfg.ClientID, ClientSecret: cfg.ClientSecret,
		RedirectURL: cfg.Origin + callbackPath,
		Scopes:      []string{"openid", cfg.Scope},
		Endpoint: oauth2.Endpoint{
			AuthURL: base + "auth", TokenURL: base + "token", AuthStyle: oauth2.AuthStyleInHeader,
		},
	}
	cfg.ClientSecret = ""
	return &Server{
		cfg: cfg, trust: trust, pool: pool, accounts: accounts,
		aeads: aeads, client: client,
		revokeAuth: "Basic " + base64.StdEncoding.EncodeToString([]byte(creds)),
		oauth:      oauthCfg,
	}, nil
}

func validOrigin(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		raw != "https://"+u.Host || strings.ToLower(u.Host) != u.Host ||
		strings.HasSuffix(raw, ":") || strings.ContainsAny(raw, "*%") || !validOriginHost(u) {
		return false
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		return err == nil && n > 0 && strconv.FormatUint(n, 10) == port
	}
	return true
}

func validOriginHost(u *url.URL) bool {
	host := u.Hostname()
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.String() == host && ip.Zone() == "" && !ip.IsUnspecified() && !ip.Is4In6() && !ip.IsMulticast() &&
			ip.Is6() == strings.HasPrefix(u.Host, "[")
	}
	return !strings.HasPrefix(u.Host, "[") && endpoint.DNSName(host)
}

func (s *Server) oauthContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, oauth2.HTTPClient, s.client)
}

func record(ctx context.Context, action, outcome string) {
	logx.WithContext(ctx).Infow("browser authentication", logx.Field("action", action), logx.Field("outcome", outcome))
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
