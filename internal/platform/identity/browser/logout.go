package browser

import (
	"context"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/web"
)

func (s *Server) logout(w http.ResponseWriter, r *http.Request) {
	if !s.sameOrigin(r) {
		reject(w, r, "logout", 403)
		return
	}
	cookie, ok := sessionCookie(r)
	if !ok {
		reject(w, r, "logout", 401)
		return
	}
	if r.ContentLength != 0 {
		w.Header().Set("Connection", "close")
	}
	ctx := r.Context()
	var refresh string
	var revokeUnavailable bool
	if cookie != "" {
		var err error
		refresh, revokeUnavailable, err = s.revoke(ctx, cookie)
		if err != nil {
			reject(w, r, "logout", 503)
			return
		}
	}
	setCookie(w, identity.SessionCookie, "")
	record(ctx, "logout", "accepted")
	if r.URL.Path == "/auth/logout/sso" {
		a, err := s.begin(w, r, "", true)
		if err != nil {
			reject(w, r, "sso", 503)
			return
		}
		params := url.Values{
			"client_id":                {s.cfg.ClientID},
			"post_logout_redirect_uri": {s.cfg.Origin + "/auth/signed-out"},
			"state":                    {a.state},
		}
		w.Header().Set("Location", s.trust.Issuer()+"/protocol/openid-connect/logout?"+params.Encode())
		w.WriteHeader(http.StatusSeeOther)
		return
	}
	setCookie(w, bindingCookie, "")
	if refresh != "" {
		s.revokeRefresh(ctx, refresh)
	} else if revokeUnavailable {
		record(ctx, "revocation", "unavailable")
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) revokeRefresh(ctx context.Context, refresh string) {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.RefreshTimeout)
	defer cancel()
	form := url.Values{"token": {refresh}, "token_type_hint": {"refresh_token"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.trust.Issuer()+"/protocol/openid-connect/revoke", strings.NewReader(form.Encode()))
	if err != nil {
		record(ctx, "revocation", "unavailable")
		return
	}
	req.SetBasicAuth(url.QueryEscape(s.cfg.ClientID), url.QueryEscape(s.cfg.ClientSecret))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := s.httpClient().Do(req)
	if err != nil {
		record(ctx, "revocation", "unavailable")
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
		reject(w, r, "sso", 400)
		return
	}
	a, err := s.claim(r, one(query["state"]), true)
	if err == nil {
		err = s.finish(r.Context(), a)
	}
	if err != nil {
		reject(w, r, "sso", status(err, 400))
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
		reject(w, r, "backchannel", 400)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	if r.ParseForm() != nil || one(r.PostForm["logout_token"]) == "" {
		reject(w, r, "backchannel", 400)
		return
	}
	id, err := s.trust.Logout(r.Context(), r.PostForm.Get("logout_token"), s.cfg.ClientID)
	if err == nil {
		err = s.revokeSID(r.Context(), id)
	}
	if err != nil {
		reject(w, r, "backchannel", status(err, 400))
		return
	}
	record(r.Context(), "backchannel", "accepted")
	w.WriteHeader(http.StatusOK)
}
