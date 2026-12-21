package browser

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"example.com/backend/internal/platform/identity"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/oauth2"
)

var ErrForbidden = errors.New("account or scope denied")

type Accounts func(ctx context.Context, issuer, subject string, login bool) (uuid.UUID, error)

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
	cfg      Config
	trust    *identity.Trust
	pool     *pgxpool.Pool
	accounts Accounts
	oauth    oauth2.Config
}

func New(cfg Config, trust *identity.Trust, pool *pgxpool.Pool, accounts Accounts) (*Server, error) {
	if trust == nil || trust.Issuer() == "" || pool == nil || accounts == nil {
		return nil, errors.New("require issuer trust, session storage and account mapping")
	}
	profile := identity.Profile{ClientID: cfg.ClientID, Audience: cfg.Audience}
	if profile.Validate() != nil || !validOrigin(cfg.Origin) || strings.TrimSpace(cfg.ClientSecret) == "" ||
		!identity.ValidScope(cfg.Scope) || cfg.Scope == "offline_access" || cfg.Scope == "openid" {
		return nil, errors.New("invalid browser client profile")
	}
	if cfg.AttemptTTL <= 0 || cfg.IdleTTL <= 0 || cfg.AbsoluteTTL < cfg.IdleTTL ||
		cfg.RefreshTimeout <= 0 || cfg.RefreshBefore < 0 {
		return nil, errors.New("invalid session or refresh limits")
	}
	if cfg.Keys[cfg.ActiveKey] == nil {
		return nil, errors.New("missing active session key")
	}
	keys := make(map[string][]byte, len(cfg.Keys))
	for version, key := range cfg.Keys {
		if strings.TrimSpace(version) == "" || len(key) != 32 {
			return nil, errors.New("expected a version and a 32-byte session key")
		}
		keys[version] = slices.Clone(key)
	}
	cfg.Keys = keys
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	base := trust.Issuer() + "/protocol/openid-connect/"
	return &Server{
		cfg: cfg, trust: trust, pool: pool, accounts: accounts,
		oauth: oauth2.Config{
			ClientID: cfg.ClientID, ClientSecret: cfg.ClientSecret,
			RedirectURL: cfg.Origin + "/auth/callback",
			Scopes:      []string{"openid", cfg.Scope},
			Endpoint: oauth2.Endpoint{
				AuthURL: base + "auth", TokenURL: base + "token", AuthStyle: oauth2.AuthStyleInHeader,
			},
		},
	}, nil
}

func validOrigin(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		raw != "https://"+u.Host || strings.HasSuffix(raw, ":") || strings.ContainsAny(raw, "*%") {
		return false
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		return err == nil && n > 0
	}
	return true
}

func (s *Server) httpClient() *http.Client {
	client := s.trust.Client()
	client.Timeout = 0
	return client
}

func (s *Server) oauthContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, oauth2.HTTPClient, s.httpClient())
}

func record(ctx context.Context, action, outcome string) {
	logx.WithContext(ctx).Infow("browser authentication", logx.Field("action", action), logx.Field("outcome", outcome))
	trace.SpanFromContext(ctx).AddEvent("browser authentication", trace.WithAttributes(
		attribute.String("action", action), attribute.String("outcome", outcome)))
}
