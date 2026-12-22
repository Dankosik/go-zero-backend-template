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

	"github.com/google/uuid"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"
)

const (
	loginPath       = "/auth/login"
	callbackPath    = "/auth/callback"
	sessionPath     = "/auth/session"
	logoutPath      = "/auth/logout"
	logoutSSOPath   = "/auth/logout/sso"
	signedOutPath   = "/auth/signed-out"
	backchannelPath = "/auth/backchannel-logout"
)

type authRoute struct {
	method, path string
	returning    bool
	handle       func(*Server, http.ResponseWriter, *http.Request)
}

var authRoutes = []authRoute{
	{method: http.MethodGet, path: loginPath, handle: (*Server).login},
	{method: http.MethodGet, path: callbackPath, returning: true, handle: (*Server).callback},
	{method: http.MethodGet, path: sessionPath, handle: (*Server).sessionView},
	{method: http.MethodPost, path: logoutPath, handle: (*Server).logout},
	{method: http.MethodPost, path: logoutSSOPath, handle: (*Server).logoutSSO},
	{method: http.MethodGet, path: signedOutPath, returning: true, handle: (*Server).signedOut},
	{method: http.MethodPost, path: backchannelPath, handle: (*Server).backchannel},
}

type accountKey struct{}

func AccountID(ctx context.Context) (uuid.UUID, bool) {
	id, ok := ctx.Value(accountKey{}).(uuid.UUID)
	return id, ok && id != uuid.Nil
}

func (s *Server) Register(server *rest.Server) {
	if server == nil {
		return
	}
	configured := s != nil && s.pool != nil
	unavailable := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Referrer-Policy", "no-referrer")
		reject(w, r, "server", http.StatusServiceUnavailable)
	}
	routes := make([]rest.Route, len(authRoutes))
	for i, spec := range authRoutes {
		handler := unavailable
		if configured {
			fn := spec.handle
			handler = func(w http.ResponseWriter, r *http.Request) { fn(s, w, r) }
		}
		routes[i] = rest.Route{Method: spec.method, Path: spec.path, Handler: handler}
	}
	server.Use(func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if web.IsHealthProbe(r) {
				next(w, r)
				return
			}
			if !configured {
				unavailable(w, r)
				return
			}
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Referrer-Policy", "no-referrer")
			if matched, valid := matchAuthRoute(r, authRoutes, s.cfg.Origin); matched {
				if !valid {
					reject(w, r, "route", http.StatusBadRequest)
					return
				}
				next(w, r)
				return
			}
			account, _, ok := s.authorize(w, r, true)
			if ok {
				next(w, r.WithContext(context.WithValue(r.Context(), accountKey{}, account)))
			}
		}
	})
	server.AddRoutes(routes)
}

func matchAuthRoute(r *http.Request, specs []authRoute, origin string) (bool, bool) {
	clean := path.Clean(r.URL.Path)
	escaped := r.URL.EscapedPath()
	for _, spec := range specs {
		if r.Method == spec.method && clean == spec.path {
			valid := escaped == spec.path &&
				(!spec.returning || ("https://"+r.Host == origin && (r.URL.Scheme == "" || r.URL.Scheme == "https")))
			return true, valid
		}
	}
	return false, false
}

func (s *Server) sessionView(w http.ResponseWriter, r *http.Request) {
	id, token, ok := s.authorize(w, r, false)
	if !ok || !web.NoBody(w, r) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.MarshalWrite(w, struct { //nolint:errchkjson // HTTP response write failure is tracked by response.Write
		ID   uuid.UUID `json:"accountId"`
		CSRF string    `json:"csrfToken"`
	}{id, token})
}

func (s *Server) authorize(w http.ResponseWriter, r *http.Request, touch bool) (uuid.UUID, string, bool) {
	cookie, err := sessionCookie(r)
	if err != nil || cookie == "" {
		reject(w, r, "session", http.StatusUnauthorized)
		return uuid.Nil, "", false
	}
	var digest [43]byte
	var hashed bool
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		if !s.sameOrigin(r) {
			reject(w, r, "csrf", http.StatusForbidden)
			return uuid.Nil, "", false
		}
		digest = csrfDigest(cookie)
		hashed = true
		if subtle.ConstantTimeCompare([]byte(one(r.Header.Values("X-Csrf-Token"))), digest[:]) != 1 {
			reject(w, r, "csrf", http.StatusForbidden)
			return uuid.Nil, "", false
		}
	}
	id, access, err := s.load(r.Context(), cookie, touch)
	if err != nil {
		if isCanceled(r.Context(), err) {
			return uuid.Nil, "", false
		}
		action := "session"
		if errors.Is(err, ErrForbidden) {
			action = "scope"
		}
		reject(w, r, action, status(err, http.StatusUnauthorized))
		return uuid.Nil, "", false
	}
	current, err := s.resolveAccount(r.Context(), access.Issuer, access.Subject, false)
	if err != nil {
		if isCanceled(r.Context(), err) {
			return uuid.Nil, "", false
		}
		reject(w, r, "account", status(err, http.StatusForbidden))
		return uuid.Nil, "", false
	}
	if current != id {
		reject(w, r, "account", http.StatusForbidden)
		return uuid.Nil, "", false
	}
	var csrf string
	if !touch {
		if !hashed {
			digest = csrfDigest(cookie)
		}
		csrf = string(digest[:])
	}
	record(r.Context(), "session", "accepted")
	return current, csrf, true
}

func (s *Server) resolveAccount(ctx context.Context, issuer, subject string, login bool) (uuid.UUID, error) {
	id, err := s.accounts(ctx, issuer, subject, login)
	if err != nil {
		if errors.Is(err, ErrForbidden) {
			return uuid.Nil, ErrForbidden
		}
		return uuid.Nil, dbErr(ctx)
	}
	if id == uuid.Nil {
		return uuid.Nil, ErrForbidden
	}
	return id, nil
}

func csrfDigest(cookie string) [43]byte {
	h := sha256.New()
	_, _ = h.Write([]byte("csrf:"))
	_, _ = h.Write([]byte(cookie))
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	var out [43]byte
	base64.RawURLEncoding.Encode(out[:], sum[:])
	return out
}

func hostCookie(name, value string) http.Cookie {
	c := http.Cookie{Name: name, Value: value, Path: "/", HttpOnly: true, Secure: true, SameSite: http.SameSiteStrictMode} //nolint:gosec // G124: sets Secure, HttpOnly, and SameSite Strict (or Lax for OIDC redirect binding)
	if name == bindingCookie {
		c.SameSite = http.SameSiteLaxMode
	}
	if value == "" {
		c.MaxAge = -1
	}
	return c
}

func setCookie(w http.ResponseWriter, name, value string) {
	c := hostCookie(name, value)
	http.SetCookie(w, &c)
}

func sessionCookie(r *http.Request) (string, error) {
	cookies := r.CookiesNamed(identity.SessionCookie)
	if len(cookies) > 1 || len(r.Header.Values("Authorization")) != 0 {
		return "", identity.ErrInvalid
	}
	if len(cookies) == 0 {
		return "", nil
	}
	if cookies[0].Value == "" {
		return "", identity.ErrInvalid
	}
	return cookies[0].Value, nil
}

func bindingValue(r *http.Request) string {
	cookies := r.CookiesNamed(bindingCookie)
	if len(cookies) != 1 {
		return ""
	}
	return cookies[0].Value
}

func (s *Server) sameOrigin(r *http.Request) bool {
	site := r.Header.Values("Sec-Fetch-Site")
	return one(r.Header.Values("Origin")) == s.cfg.Origin && (len(site) == 0 || one(site) == "same-origin")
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
