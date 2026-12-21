package browser

import (
	"errors"
	"net/http"
	"net/url"
	"strings"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/web"

	"github.com/google/uuid"
	"golang.org/x/oauth2"
)

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	previous, ok := sessionCookie(r)
	if !ok || r.URL.RawQuery != "" || len(r.CookiesNamed(bindingCookie)) > 1 {
		reject(w, r, "login", 400)
		return
	}
	if !web.NoBody(w, r) {
		return
	}
	a, err := s.begin(w, r, previous, false)
	if err != nil {
		reject(w, r, "login", 503)
		return
	}
	w.Header().Set("Location", s.oauth.AuthCodeURL(a.state, oauth2.S256ChallengeOption(a.verifier), oauth2.SetAuthURLParam("nonce", a.nonce)))
	w.WriteHeader(http.StatusFound)
	record(r.Context(), "login", "started")
}

func (s *Server) callback(w http.ResponseWriter, r *http.Request) {
	if !web.NoBody(w, r) {
		return
	}
	ctx := r.Context()
	q, err := url.ParseQuery(r.URL.RawQuery)
	_, ok := sessionCookie(r)
	if err != nil || !ok || one(q["iss"]) != s.trust.Issuer() || one(q["code"]) == "" || q.Has("error") {
		reject(w, r, "callback", 400)
		return
	}
	a, err := s.claim(r, one(q["state"]), false)
	if err != nil {
		reject(w, r, "callback", status(err, 400))
		return
	}
	token, err := s.oauth.Exchange(s.oauthContext(ctx), q.Get("code"), oauth2.VerifierOption(a.verifier))
	if err != nil {
		code := http.StatusServiceUnavailable
		if e, ok := errors.AsType[*oauth2.RetrieveError](err); ok && e.ErrorCode == "invalid_grant" {
			code = http.StatusBadRequest
		}
		reject(w, r, "exchange", code)
		return
	}
	idToken, _ := token.Extra("id_token").(string)
	if !strings.EqualFold(token.TokenType, "Bearer") || token.RefreshToken == "" || idToken == "" {
		reject(w, r, "exchange", 400)
		return
	}
	id, err := s.trust.ID(ctx, idToken, s.cfg.ClientID, a.nonce, token.AccessToken, false)
	if err != nil {
		reject(w, r, "id_token", status(err, 400))
		return
	}
	access, err := s.trust.Access(ctx, token.AccessToken, identity.Profile{ClientID: s.cfg.ClientID, Audience: s.cfg.Audience})
	if err != nil {
		reject(w, r, "access_token", status(err, 400))
		return
	}
	if id.Issuer != access.Issuer || id.Subject != access.Subject || (access.SID != "" && access.SID != id.SID) {
		reject(w, r, "callback", 400)
		return
	}
	if !access.HasScope(s.cfg.Scope) {
		reject(w, r, "scope", 403)
		return
	}
	if err := s.finish(ctx, a); err != nil {
		reject(w, r, "callback", status(err, 400))
		return
	}
	account, err := s.accounts(ctx, id.Issuer, id.Subject, true)
	if err != nil || account == uuid.Nil {
		code := http.StatusForbidden
		if err != nil && !errors.Is(err, ErrForbidden) {
			code = http.StatusServiceUnavailable
		}
		reject(w, r, "account", code)
		return
	}
	cookie, err := s.create(ctx, a.previous, account, id, access, token.AccessToken, token.RefreshToken, a.nonce)
	if err != nil {
		reject(w, r, "callback", status(err, 400))
		return
	}
	setCookie(w, bindingCookie, "")
	setCookie(w, identity.SessionCookie, cookie)
	w.Header().Set("Location", "/")
	w.WriteHeader(http.StatusSeeOther)
	record(ctx, "callback", "accepted")
}
