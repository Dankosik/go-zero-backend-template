package browser

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"strings"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"
)

func (s *Server) logout(w http.ResponseWriter, r *http.Request) {
	if !s.sameOrigin(r) {
		reject(w, r, "logout", http.StatusForbidden)
		return
	}
	cookie, err := sessionCookie(r)
	if err != nil {
		reject(w, r, "logout", http.StatusUnauthorized)
		return
	}
	web.CloseUnread(w, r)
	ctx := r.Context()
	refresh, revokeUnavailable, err := s.revoke(ctx, cookie, bindingValue(r))
	if err != nil {
		if isCanceled(ctx, err) {
			return
		}
		reject(w, r, "logout", http.StatusServiceUnavailable)
		return
	}
	setCookie(w, identity.SessionCookie, "")
	setCookie(w, bindingCookie, "")
	record(ctx, "logout", "accepted")
	if refresh != "" {
		s.revokeRefresh(ctx, refresh)
	} else if revokeUnavailable {
		record(ctx, "revocation", "unavailable")
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) logoutSSO(w http.ResponseWriter, r *http.Request) {
	if !s.sameOrigin(r) {
		reject(w, r, "logout", http.StatusForbidden)
		return
	}
	cookie, err := sessionCookie(r)
	if err != nil {
		reject(w, r, "logout", http.StatusUnauthorized)
		return
	}
	web.CloseUnread(w, r)
	ctx := r.Context()
	if err := s.deleteSessionOnly(ctx, cookie, bindingValue(r)); err != nil {
		if isCanceled(ctx, err) {
			return
		}
		reject(w, r, "logout", http.StatusServiceUnavailable)
		return
	}
	setCookie(w, identity.SessionCookie, "")
	record(ctx, "logout", "accepted")
	state, err := s.beginLogout(w, r, "")
	if err != nil {
		setCookie(w, bindingCookie, "")
		if isCanceled(ctx, err) {
			return
		}
		reject(w, r, "sso", http.StatusServiceUnavailable)
		return
	}
	params := url.Values{
		"client_id":                {s.cfg.ClientID},
		"post_logout_redirect_uri": {s.cfg.Origin + signedOutPath},
		"state":                    {state},
	}
	w.Header().Set("Location", s.trust.Issuer()+"/protocol/openid-connect/logout?"+params.Encode())
	w.WriteHeader(http.StatusSeeOther)
}

func (s *Server) revokeRefresh(ctx context.Context, refresh string) {
	callCtx, cancel := context.WithTimeout(ctx, s.cfg.RefreshTimeout)
	defer cancel()
	form := url.Values{"token": {refresh}, "token_type_hint": {"refresh_token"}}
	req, err := http.NewRequestWithContext(callCtx, http.MethodPost, s.trust.Issuer()+"/protocol/openid-connect/revoke", strings.NewReader(form.Encode()))
	if err != nil {
		record(ctx, "revocation", "unavailable")
		return
	}
	req.SetBasicAuth(url.QueryEscape(s.cfg.ClientID), url.QueryEscape(s.cfg.ClientSecret))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := s.client.Do(req)
	if err != nil {
		if !errors.Is(ctx.Err(), context.Canceled) {
			record(ctx, "revocation", "unavailable")
		}
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		record(ctx, "revocation", "unavailable")
		return
	}
	record(ctx, "revocation", "accepted")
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
	if err := s.consumeLogout(r, one(query["state"])); err != nil {
		if isCanceled(r.Context(), err) {
			return
		}
		reject(w, r, "sso", status(err, http.StatusBadRequest))
		return
	}
	setCookie(w, bindingCookie, "")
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
	if err != nil || len(r.PostForm) != 1 || one(r.PostForm["logout_token"]) == "" {
		reject(w, r, "backchannel", http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	id, err := s.trust.VerifyLogout(ctx, r.PostForm.Get("logout_token"), s.cfg.ClientID)
	if err == nil {
		err = s.revokeSID(ctx, id)
	}
	if err != nil {
		if isCanceled(ctx, err) {
			return
		}
		reject(w, r, "backchannel", status(err, http.StatusBadRequest))
		return
	}
	record(ctx, "backchannel", "accepted")
	w.WriteHeader(http.StatusOK)
}
