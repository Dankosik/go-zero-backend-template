package browser

import (
	"crypto/subtle"
	"encoding/base64"
	"encoding/json/v2"
	"math"
	"net/http"
	"time"

	identity "example.com/backend/internal/platform/identity/bearer"
)

const authCookie = "__Host-authorization"

type authState struct {
	State                     string `json:"s"`
	Verifier                  string `json:"v,omitempty"`
	Nonce                     string `json:"n,omitempty"`
	Origin                    string `json:"o"`
	SigningOut                bool   `json:"out,omitempty"`
	ExpiresAtUnixNano         int64  `json:"exp"`
	PreviousSessionCookieHash []byte `json:"prev,omitempty"`
}

func (s *Server) sealState(w http.ResponseWriter, st authState) error {
	st.Origin = s.cfg.Origin
	st.ExpiresAtUnixNano = s.cfg.Now().Add(s.cfg.AttemptTTL).UnixNano()
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	ct := s.aeads[0].Seal(nil, nil, raw, s.aad) //nolint:gosec // G407: NewGCMWithRandomNonce requires nil nonce and generates a random nonce per Seal
	maxAge := max(1, int(math.Ceil(s.cfg.AttemptTTL.Seconds())))
	http.SetCookie(w, hostCookie(authCookie, base64.RawURLEncoding.EncodeToString(ct), maxAge))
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
		!s.cfg.Now().Before(time.Unix(0, st.ExpiresAtUnixNano)) ||
		subtle.ConstantTimeCompare([]byte(state), []byte(st.State)) != 1 {
		return authState{}, false
	}
	return st, true
}

func setSessionCookie(w http.ResponseWriter, value string) {
	http.SetCookie(w, hostCookie(identity.SessionCookie, value, 0))
}

func clearCookie(w http.ResponseWriter, name string) {
	http.SetCookie(w, hostCookie(name, "", -1))
}

func hostCookie(name, value string, maxAge int) *http.Cookie {
	sameSite := http.SameSiteStrictMode
	if name == authCookie {
		sameSite = http.SameSiteLaxMode
	}
	return &http.Cookie{ //nolint:gosec // G124: sets Secure, HttpOnly, and SameSite Strict (or Lax for OIDC redirect binding)
		Name: name, Value: value, Path: "/", HttpOnly: true, Secure: true, SameSite: sameSite, MaxAge: maxAge,
	}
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
