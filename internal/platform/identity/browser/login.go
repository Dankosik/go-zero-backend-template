package browser

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"

	"golang.org/x/oauth2"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"
)

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	previous, err := sessionCookie(r)
	bindings := r.CookiesNamed(bindingCookie)
	if err != nil || r.URL.RawQuery != "" || len(bindings) > 1 {
		reject(w, r, "login", http.StatusBadRequest)
		return
	}
	if !web.NoBody(w, r) {
		return
	}
	var priorBinding string
	if len(bindings) == 1 {
		priorBinding = bindings[0].Value
	}
	a, err := s.beginLogin(w, r, previous, priorBinding)
	if err != nil {
		if isCanceled(r.Context(), err) {
			return
		}
		reject(w, r, "login", http.StatusServiceUnavailable)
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
	_, cookieErr := sessionCookie(r)
	if err != nil || cookieErr != nil || one(q["iss"]) != s.trust.Issuer() || one(q["code"]) == "" || q.Has("error") {
		reject(w, r, "callback", http.StatusBadRequest)
		return
	}
	a, err := s.claim(r, one(q["state"]))
	if err != nil {
		if isCanceled(ctx, err) {
			return
		}
		reject(w, r, "callback", status(err, http.StatusBadRequest))
		return
	}
	exchangeCtx, cancel := context.WithTimeout(ctx, s.cfg.RefreshTimeout)
	defer cancel()
	token, err := s.oauth.Exchange(s.oauthContext(exchangeCtx), q.Get("code"), oauth2.VerifierOption(a.verifier))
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
	idToken, _ := token.Extra("id_token").(string)
	if !strings.EqualFold(token.TokenType, "Bearer") || token.RefreshToken == "" || idToken == "" {
		reject(w, r, "exchange", http.StatusBadRequest)
		return
	}
	id, err := s.trust.VerifyLoginID(ctx, idToken, identity.IDBinding{
		ClientID: s.cfg.ClientID, Nonce: a.nonce, AccessToken: token.AccessToken,
	})
	if err != nil {
		if isCanceled(ctx, err) {
			return
		}
		reject(w, r, "id_token", status(err, http.StatusBadRequest))
		return
	}
	access, err := s.trust.Access(ctx, token.AccessToken, identity.Profile{ClientID: s.cfg.ClientID, Audience: s.cfg.Audience})
	if err != nil {
		if isCanceled(ctx, err) {
			return
		}
		reject(w, r, "access_token", status(err, http.StatusBadRequest))
		return
	}
	if id.Issuer != access.Issuer || id.Subject != access.Subject || (access.SID != "" && access.SID != id.SID) {
		reject(w, r, "callback", http.StatusBadRequest)
		return
	}
	if !access.HasScope(s.cfg.Scope) {
		reject(w, r, "scope", http.StatusForbidden)
		return
	}
	account, err := s.resolveAccount(ctx, AccountQuery{Issuer: id.Issuer, Subject: id.Subject, Provision: true})
	if err != nil {
		if isCanceled(ctx, err) {
			return
		}
		reject(w, r, "account", status(err, http.StatusForbidden))
		return
	}
	cookie, err := s.create(ctx, a, account, id, tokens{
		Access:    token.AccessToken,
		Refresh:   token.RefreshToken,
		Nonce:     a.nonce,
		Scope:     access.Scope,
		ExpiresAt: access.ExpiresAt,
	})
	if err != nil {
		if isCanceled(ctx, err) {
			return
		}
		reject(w, r, "callback", status(err, http.StatusBadRequest))
		return
	}
	setCookie(w, bindingCookie, "")
	setCookie(w, identity.SessionCookie, cookie)
	w.Header().Set("Location", "/")
	w.WriteHeader(http.StatusSeeOther)
	record(ctx, "callback", "accepted")
}
