package browser

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"net/http"
	"path"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/web"

	"github.com/google/uuid"
	"github.com/zeromicro/go-zero/rest"
)

type accountKey struct{}

func AccountID(ctx context.Context) (uuid.UUID, bool) {
	id, ok := ctx.Value(accountKey{}).(uuid.UUID)
	return id, ok && id != uuid.Nil
}

func (s *Server) Register(server *rest.Server) {
	if server == nil {
		return
	}
	if s == nil || s.pool == nil || s.trust == nil || s.trust.Issuer() == "" || s.accounts == nil || s.cfg.Origin == "" {
		unavailable := func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Referrer-Policy", "no-referrer")
			reject(w, r, "server", http.StatusServiceUnavailable)
		}
		server.Use(func(next http.HandlerFunc) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				escaped := r.URL.EscapedPath()
				if r.Method == http.MethodGet && (escaped == "/livez" || escaped == "/readyz") {
					next(w, r)
					return
				}
				unavailable(w, r)
			}
		})
		server.AddRoutes([]rest.Route{
			{Method: "GET", Path: "/auth/login", Handler: unavailable},
			{Method: "GET", Path: "/auth/callback", Handler: unavailable},
			{Method: "GET", Path: "/auth/session", Handler: unavailable},
			{Method: "POST", Path: "/auth/logout", Handler: unavailable},
			{Method: "POST", Path: "/auth/logout/sso", Handler: unavailable},
			{Method: "GET", Path: "/auth/signed-out", Handler: unavailable},
			{Method: "POST", Path: "/auth/backchannel-logout", Handler: unavailable},
		})
		return
	}
	routes := []rest.Route{
		{Method: "GET", Path: "/auth/login", Handler: s.login},
		{Method: "GET", Path: "/auth/callback", Handler: s.callback},
		{Method: "GET", Path: "/auth/session", Handler: s.sessionView},
		{Method: "POST", Path: "/auth/logout", Handler: s.logout},
		{Method: "POST", Path: "/auth/logout/sso", Handler: s.logout},
		{Method: "GET", Path: "/auth/signed-out", Handler: s.signedOut},
		{Method: "POST", Path: "/auth/backchannel-logout", Handler: s.backchannel},
	}
	server.Use(func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			escaped := r.URL.EscapedPath()
			if r.Method == "GET" && (escaped == "/livez" || escaped == "/readyz") {
				next(w, r)
				return
			}
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Referrer-Policy", "no-referrer")
			clean := path.Clean(r.URL.Path)
			for _, route := range routes {
				if r.Method == route.Method && clean == route.Path {
					returning := clean == "/auth/callback" || clean == "/auth/signed-out"
					if escaped != route.Path || returning && ("https://"+r.Host != s.cfg.Origin || r.URL.Scheme != "" && r.URL.Scheme != "https") {
						reject(w, r, "route", 400)
						return
					}
					next(w, r)
					return
				}
			}
			account, _, ok := s.authorize(w, r, true)
			if ok {
				next(w, r.WithContext(context.WithValue(r.Context(), accountKey{}, account)))
			}
		}
	})
	server.AddRoutes(routes)
}

func (s *Server) sessionView(w http.ResponseWriter, r *http.Request) {
	id, token, ok := s.authorize(w, r, false)
	if !ok || !web.NoBody(w, r) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.MarshalWrite(w, struct {
		ID   uuid.UUID `json:"accountId"`
		CSRF string    `json:"csrfToken"`
	}{id, token})
}

func (s *Server) authorize(w http.ResponseWriter, r *http.Request, touch bool) (uuid.UUID, string, bool) {
	cookie, ok := sessionCookie(r)
	if !ok || cookie == "" {
		reject(w, r, "session", 401)
		return uuid.Nil, "", false
	}
	digest := sha256.Sum256([]byte("csrf:" + cookie))
	csrf := base64.RawURLEncoding.EncodeToString(digest[:])
	if r.Method != "GET" && r.Method != "HEAD" && (!s.sameOrigin(r) ||
		subtle.ConstantTimeCompare([]byte(one(r.Header.Values("X-CSRF-Token"))), []byte(csrf)) != 1) {
		reject(w, r, "csrf", 403)
		return uuid.Nil, "", false
	}
	id, access, err := s.load(r.Context(), cookie, touch)
	if err != nil {
		reject(w, r, "session", status(err, 401))
		return uuid.Nil, "", false
	}
	current, err := s.accounts(r.Context(), access.Issuer, access.Subject, false)
	if err != nil || current == uuid.Nil || current != id {
		code := http.StatusForbidden
		if err != nil && !errors.Is(err, ErrForbidden) {
			code = http.StatusServiceUnavailable
		}
		reject(w, r, "account", code)
		return uuid.Nil, "", false
	}
	record(r.Context(), "session", "accepted")
	return current, csrf, true
}

func sessionCookie(r *http.Request) (string, bool) {
	cookies := r.CookiesNamed(identity.SessionCookie)
	if len(cookies) > 1 || len(r.Header.Values("Authorization")) != 0 {
		return "", false
	}
	if len(cookies) == 0 {
		return "", true
	}
	return cookies[0].Value, cookies[0].Value != ""
}

func (s *Server) sameOrigin(r *http.Request) bool {
	site := r.Header.Values("Sec-Fetch-Site")
	return s.cfg.Origin != "" && one(r.Header.Values("Origin")) == s.cfg.Origin && (len(site) == 0 || one(site) == "same-origin")
}

func one(values []string) string {
	if len(values) != 1 {
		return ""
	}
	return values[0]
}

func status(err error, invalid int) int {
	switch {
	case errors.Is(err, ErrForbidden):
		return http.StatusForbidden
	case errors.Is(err, identity.ErrInvalid):
		return invalid
	default:
		return http.StatusServiceUnavailable
	}
}

func reject(w http.ResponseWriter, r *http.Request, action string, code int) {
	if r.ContentLength != 0 {
		w.Header().Set("Connection", "close")
	}
	if code == http.StatusServiceUnavailable {
		record(r.Context(), action, "unavailable")
		web.DependencyUnavailable(w)
		return
	}
	record(r.Context(), action, "denied")
	web.Problem(w, code)
}
