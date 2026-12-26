package browser

import (
	"context"
	"crypto/rand"
	"errors"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"uuid"

	"golang.org/x/oauth2"

	identity "example.com/backend/internal/platform/identity/bearer"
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

// AccountID returns the authenticated account UUID attached by Server.Handler.
func AccountID(ctx context.Context) (uuid.UUID, bool) {
	id, ok := ctx.Value(accountKey{}).(uuid.UUID)
	return id, ok && id != uuid.Nil()
}

// Handler wraps protected with browser session authentication, CSRF protection, and /auth/* routes.
func (s *Server) Handler(protected http.Handler) http.Handler {
	if s == nil || s.pool == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Referrer-Policy", "no-referrer")
			reject(w, r, "server", http.StatusServiceUnavailable)
		})
	}
	if protected == nil {
		protected = http.NotFoundHandler()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Referrer-Policy", "no-referrer")
		if spec, matched, valid := matchAuthRoute(r, authRoutes, s.cfg.Origin); matched {
			if !valid {
				reject(w, r, "route", http.StatusBadRequest)
				return
			}
			r.Pattern = spec.method + " " + spec.path
			spec.handle(s, w, r)
			return
		}
		if account, ok := s.authorize(w, r, extendIdleDeadline); ok {
			req := r.WithContext(context.WithValue(r.Context(), accountKey{}, account))
			defer func() {
				if r.Pattern == "" && req.Pattern != "" {
					r.Pattern = req.Pattern
				}
			}()
			protected.ServeHTTP(w, req)
		}
	})
}

func matchAuthRoute(r *http.Request, specs []authRoute, origin string) (spec authRoute, matched, valid bool) {
	clean, escaped := path.Clean(r.URL.Path), r.URL.EscapedPath()
	for _, spec := range specs {
		if r.Method == spec.method && clean == spec.path {
			ok := escaped == spec.path &&
				(!spec.returning || ("https://"+r.Host == origin && (r.URL.Scheme == "" || r.URL.Scheme == "https")))
			return spec, true, ok
		}
	}
	return authRoute{}, false, false
}

func (s *Server) sessionView(w http.ResponseWriter, r *http.Request) {
	id, ok := s.authorize(w, r, leaveIdleDeadline)
	if !ok || !web.NoBody(w, r) {
		return
	}
	web.JSON(w, http.StatusOK, struct {
		ID uuid.UUID `json:"accountId"`
	}{ID: id}, "")
}

func (s *Server) authorize(w http.ResponseWriter, r *http.Request, mode idleDeadlineMode) (uuid.UUID, bool) {
	cookie, err := sessionCookie(r)
	if err != nil || cookie == "" {
		reject(w, r, "session", http.StatusUnauthorized)
		return uuid.Nil(), false
	}
	if !s.checkCSRF(w, r, "csrf") {
		return uuid.Nil(), false
	}
	row, err := s.loadSession(r.Context(), cookie, mode)
	if err != nil {
		rejectErr(w, r, "session", err, http.StatusUnauthorized)
		return uuid.Nil(), false
	}
	current, err := s.resolveAccount(r.Context(), AccountQuery{Issuer: s.trust.Issuer(), Subject: row.subject})
	if err != nil {
		rejectErr(w, r, "account", err, http.StatusForbidden)
		return uuid.Nil(), false
	}
	if current != row.account {
		reject(w, r, "account", http.StatusForbidden)
		return uuid.Nil(), false
	}
	record(r.Context(), "session", "accepted")
	return current, true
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

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	previous, err := sessionCookie(r)
	if err != nil || r.URL.RawQuery != "" || len(r.CookiesNamed(authCookie)) > 1 {
		reject(w, r, "login", http.StatusBadRequest)
		return
	}
	if !web.NoBody(w, r) {
		return
	}
	ep, err := s.trust.Endpoints(r.Context())
	if err != nil || ep.AuthURL == "" {
		if !isCanceled(r.Context(), err) {
			reject(w, r, "login", http.StatusServiceUnavailable)
		}
		return
	}
	state, verifier, nonce := rand.Text(), oauth2.GenerateVerifier(), rand.Text()
	var prev []byte
	if previous != "" {
		prev = cookieHash(previous)
	}
	if err := s.sealState(w, authState{
		State: state, Verifier: verifier, Nonce: nonce, PreviousSessionCookieHash: prev,
	}); err != nil {
		reject(w, r, "login", http.StatusServiceUnavailable)
		return
	}
	oauthCfg := s.oauthConfig(ep)
	w.Header().Set("Location", oauthCfg.AuthCodeURL(state, oauth2.S256ChallengeOption(verifier), oauth2.SetAuthURLParam("nonce", nonce)))
	w.WriteHeader(http.StatusFound)
	record(r.Context(), "login", "started")
}

func (s *Server) callback(w http.ResponseWriter, r *http.Request) {
	if !web.NoBody(w, r) {
		return
	}
	ctx := r.Context()
	q, err := url.ParseQuery(r.URL.RawQuery)
	_, cookieErr := sessionCookie(r)
	authorizationCode, issuer := one(q["code"]), one(q["iss"])
	if err != nil || cookieErr != nil || authorizationCode == "" || q.Has("error") ||
		(q.Has("iss") && issuer != s.trust.Issuer()) {
		reject(w, r, "callback", http.StatusBadRequest)
		return
	}
	st, ok := s.openState(r, one(q["state"]), false)
	if !ok {
		reject(w, r, "callback", http.StatusBadRequest)
		return
	}
	ep, err := s.trust.Endpoints(ctx)
	if err != nil || ep.TokenURL == "" {
		if !isCanceled(ctx, err) {
			reject(w, r, "exchange", http.StatusServiceUnavailable)
		}
		return
	}
	if ep.AuthResponseISS && issuer != s.trust.Issuer() {
		reject(w, r, "callback", http.StatusBadRequest)
		return
	}
	exchangeCtx, cancel := context.WithTimeout(ctx, s.cfg.TokenTimeout)
	defer cancel()
	oauthCfg := s.oauthConfig(ep)
	token, err := oauthCfg.Exchange(context.WithValue(exchangeCtx, oauth2.HTTPClient, s.client), authorizationCode, oauth2.VerifierOption(st.Verifier))
	if err != nil {
		if isCanceled(ctx, err) {
			return
		}
		code := http.StatusServiceUnavailable
		if e, ok := errors.AsType[*oauth2.RetrieveError](err); ok && e.ErrorCode == "invalid_grant" {
			code = http.StatusBadRequest
		}
		reject(w, r, "exchange", code)
		return
	}
	id, ok := s.verifyCallbackTokens(w, r, token, st.Nonce)
	if !ok {
		return
	}
	account, err := s.resolveAccount(ctx, AccountQuery{Issuer: id.Issuer, Subject: id.Subject, Provision: true})
	if err != nil {
		rejectErr(w, r, "account", err, http.StatusForbidden)
		return
	}
	cookie, err := s.createSession(ctx, st.PreviousSessionCookieHash, account, id)
	if err != nil {
		rejectErr(w, r, "callback", err, http.StatusBadRequest)
		return
	}
	clearCookie(w, authCookie)
	setSessionCookie(w, cookie)
	w.Header().Set("Location", "/")
	w.WriteHeader(http.StatusSeeOther)
	record(ctx, "callback", "accepted")
}

func (s *Server) verifyCallbackTokens(w http.ResponseWriter, r *http.Request, token *oauth2.Token, nonce string) (identity.Principal, bool) {
	ctx := r.Context()
	idToken, _ := token.Extra("id_token").(string)
	if !strings.EqualFold(token.TokenType, "Bearer") || idToken == "" {
		reject(w, r, "exchange", http.StatusBadRequest)
		return identity.Principal{}, false
	}
	id, err := s.trust.VerifyLoginID(ctx, idToken, identity.IDBinding{
		ClientID: s.cfg.ClientID, Nonce: nonce, AccessToken: token.AccessToken,
	})
	if err != nil {
		rejectErr(w, r, "id_token", err, http.StatusBadRequest)
		return identity.Principal{}, false
	}
	if s.cfg.Scope != "" {
		access, err := s.trust.Access(ctx, token.AccessToken, identity.Profile{ClientID: s.cfg.ClientID, Audience: s.cfg.Audience})
		if err != nil {
			rejectErr(w, r, "access_token", err, http.StatusBadRequest)
			return identity.Principal{}, false
		}
		if id.Issuer != access.Issuer || id.Subject != access.Subject || (access.SID != "" && access.SID != id.SID) {
			reject(w, r, "callback", http.StatusBadRequest)
			return identity.Principal{}, false
		}
		if !access.HasScope(s.cfg.Scope) {
			reject(w, r, "scope", http.StatusForbidden)
			return identity.Principal{}, false
		}
	}
	return id, true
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

func (s *Server) endSession(w http.ResponseWriter, r *http.Request) bool {
	if !s.checkCSRF(w, r, "logout") {
		return false
	}
	cookie, err := sessionCookie(r)
	if err != nil {
		reject(w, r, "logout", http.StatusUnauthorized)
		return false
	}
	web.CloseUnread(w, r)
	if err := s.deleteSession(r.Context(), cookie); err != nil {
		rejectErr(w, r, "logout", err, http.StatusServiceUnavailable)
		return false
	}
	clearCookie(w, identity.SessionCookie)
	record(r.Context(), "logout", "accepted")
	return true
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request) {
	if !s.endSession(w, r) {
		return
	}
	clearCookie(w, authCookie)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) logoutSSO(w http.ResponseWriter, r *http.Request) {
	if !s.endSession(w, r) {
		return
	}
	ep, err := s.trust.Endpoints(r.Context())
	if err != nil {
		clearCookie(w, authCookie)
		rejectErr(w, r, "sso", err, http.StatusServiceUnavailable)
		return
	}
	if ep.EndSessionURL == "" {
		clearCookie(w, authCookie)
		w.Header().Set("Location", "/")
		w.WriteHeader(http.StatusSeeOther)
		return
	}
	state := rand.Text()
	if err := s.sealState(w, authState{State: state, SigningOut: true}); err != nil {
		clearCookie(w, authCookie)
		reject(w, r, "sso", http.StatusServiceUnavailable)
		return
	}
	params := url.Values{
		"client_id":                {s.cfg.ClientID},
		"post_logout_redirect_uri": {s.cfg.Origin + signedOutPath},
		"state":                    {state},
	}
	w.Header().Set("Location", ep.EndSessionURL+"?"+params.Encode())
	w.WriteHeader(http.StatusSeeOther)
}

func (s *Server) signedOut(w http.ResponseWriter, r *http.Request) {
	if !web.NoBody(w, r) {
		return
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || query.Has("error") {
		reject(w, r, "sso", http.StatusBadRequest)
		return
	}
	if _, ok := s.openState(r, one(query["state"]), true); !ok {
		reject(w, r, "sso", http.StatusBadRequest)
		return
	}
	clearCookie(w, authCookie)
	record(r.Context(), "sso", "returned")
	w.Header().Set("Location", "/")
	w.WriteHeader(http.StatusSeeOther)
}

func (s *Server) backchannel(w http.ResponseWriter, r *http.Request) {
	const limit = 64 << 10
	media, _, err := mime.ParseMediaType(one(r.Header.Values("Content-Type")))
	if err != nil || media != "application/x-www-form-urlencoded" || r.URL.RawQuery != "" ||
		r.ContentLength > limit || len(r.Header.Values("Content-Encoding")) != 0 {
		reject(w, r, "backchannel", http.StatusBadRequest)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	err = r.ParseForm()
	if errors.Is(err, os.ErrDeadlineExceeded) {
		reject(w, r, "backchannel", http.StatusRequestTimeout)
		return
	}
	logoutToken := one(r.PostForm["logout_token"])
	if err != nil || len(r.PostForm) != 1 || logoutToken == "" {
		reject(w, r, "backchannel", http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	id, err := s.trust.VerifyLogout(ctx, logoutToken, s.cfg.ClientID)
	if err == nil {
		err = s.revokeSID(ctx, id)
	}
	if err != nil {
		rejectErr(w, r, "backchannel", err, http.StatusBadRequest)
		return
	}
	record(ctx, "backchannel", "accepted")
	w.WriteHeader(http.StatusOK)
}

func (s *Server) resolveAccount(ctx context.Context, q AccountQuery) (uuid.UUID, error) {
	id, err := s.accounts(ctx, q)
	if err != nil {
		if errors.Is(err, ErrForbidden) {
			return uuid.Nil(), ErrForbidden
		}
		return uuid.Nil(), dbErr(ctx)
	}
	if id == uuid.Nil() {
		return uuid.Nil(), ErrForbidden
	}
	return id, nil
}

func one(values []string) string {
	if len(values) != 1 {
		return ""
	}
	return values[0]
}

func rejectErr(w http.ResponseWriter, r *http.Request, action string, err error, invalid int) {
	if !isCanceled(r.Context(), err) {
		reject(w, r, action, status(err, invalid))
	}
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
