package browser

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MicahParks/jwkset"
	"github.com/golang-jwt/jwt/v5"

	"example.com/backend/internal/platform/identity"
)

type oidcSigningKey struct {
	private *rsa.PrivateKey
	public  jwkset.JWKMarshal
}

func newOIDCSigningKey(t *testing.T, kid string) oidcSigningKey {
	t.Helper()
	private, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	jwk, err := jwkset.NewJWKFromKey(&private.PublicKey, jwkset.JWKOptions{
		Metadata: jwkset.JWKMetadataOptions{KID: kid, USE: "sig", ALG: "RS256"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return oidcSigningKey{private: private, public: jwk.Marshal()}
}

func (k oidcSigningKey) sign(t *testing.T, typ string, c jwt.MapClaims) string {
	t.Helper()
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, c)
	token.Header["typ"] = typ
	token.Header["kid"] = k.public.KID
	raw, err := token.SignedString(k.private)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

type oidcKeySource struct {
	cfg     identity.Config
	handler atomic.Value
	clock   atomic.Int64
}

func newOIDCKeySource(t *testing.T) *oidcKeySource {
	t.Helper()
	s := &oidcKeySource{}
	s.handle(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.handler.Load().(http.HandlerFunc)(w, r)
	}))
	t.Cleanup(server.Close)
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	s.clock.Store(time.Now().Unix())
	s.cfg = identity.Config{
		Issuer: server.URL + "/realms/test", Roots: roots, MaxAge: 2 * time.Minute, RefreshInterval: time.Minute,
		Timeout: 2 * time.Second, MaxBytes: 4096, Now: func() time.Time { return time.Unix(s.clock.Load(), 0) },
	}
	return s
}

func (s *oidcKeySource) handle(h http.HandlerFunc) { s.handler.Store(h) }

func (s *oidcKeySource) publish(entries ...jwkset.JWKMarshal) {
	s.handle(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(jwkset.JWKSMarshal{Keys: entries})
	})
}

func (s *oidcKeySource) trust(t *testing.T) *identity.Trust {
	t.Helper()
	trust, err := identity.NewTrust(s.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	return trust
}

func (s *oidcKeySource) claims(typ string) jwt.MapClaims {
	c := jwt.MapClaims{"sub": "user", "iss": s.cfg.Issuer, "aud": "web", "iat": s.clock.Load(), "exp": s.clock.Load() + 600, "sid": "session"}
	switch typ {
	case "JWT":
		c["nonce"] = "nonce"
	case "logout+jwt":
		c["jti"] = "logout"
		c["events"] = map[string]any{"http://schemas.openid.net/event/backchannel-logout": struct{}{}}
	}
	return c
}

func TestVerifyIDBindsLoginAndRefreshedTokens(t *testing.T) {
	s := newOIDCKeySource(t)
	key := newOIDCSigningKey(t, "key")
	s.publish(key.public)
	trust := s.trust(t)
	c := s.claims("JWT")
	c["azp"] = "web"
	digest := sha256.Sum256([]byte("access"))
	c["at_hash"] = base64.RawURLEncoding.EncodeToString(digest[:len(digest)/2])
	check := func(refresh bool, nonce, access string, want error) {
		t.Helper()
		id, err := VerifyID(t.Context(), trust, key.sign(t, "JWT", c), "web", nonce, access, refresh)
		if !errors.Is(err, want) || (want == nil && id.Subject != "user") || (want != nil && id != (Identity{})) {
			t.Fatalf("refresh %t, verified identity %t, error %v, want %v", refresh, id.Subject != "", err, want)
		}
	}
	for _, refresh := range []bool{false, true} {
		check(refresh, "nonce", "access", nil)
		check(refresh, "different", "access", identity.ErrInvalid)
		check(refresh, "nonce", "another-access", identity.ErrInvalid)
		check(refresh, "nonce", "", identity.ErrInvalid)
	}
	for _, badHash := range []any{nil, "", 123} {
		bad := s.claims("JWT")
		bad["at_hash"] = badHash
		if _, err := VerifyID(t.Context(), trust, key.sign(t, "JWT", bad), "web", "nonce", "access", false); err != identity.ErrInvalid {
			t.Fatalf("at_hash=%v returned %v, want ErrInvalid", badHash, err)
		}
	}
	delete(c, "nonce")
	check(false, "nonce", "access", identity.ErrInvalid)
	check(true, "nonce", "access", nil)
	c["nonce"] = nil
	check(true, "nonce", "access", identity.ErrInvalid)
	delete(c, "nonce")
	delete(c, "sub")
	check(true, "nonce", "access", identity.ErrInvalid)
}

func TestVerifyIDAndLogoutRejectMisdirectedOrUnverifiedTokens(t *testing.T) {
	s := newOIDCKeySource(t)
	key := newOIDCSigningKey(t, "key")
	other := newOIDCSigningKey(t, "key")
	s.publish(key.public)
	trust := s.trust(t)
	for _, typ := range []string{"JWT", "logout+jwt"} {
		t.Run(typ, func(t *testing.T) {
			reject := func(raw string) {
				t.Helper()
				var id Identity
				var err error
				if typ == "JWT" {
					id, err = VerifyID(t.Context(), trust, raw, "web", "nonce", "access", false)
				} else {
					id, err = VerifyLogout(t.Context(), trust, raw, "web")
				}
				if err != identity.ErrInvalid || id != (Identity{}) {
					t.Fatalf("expected rejection, got %v", err)
				}
			}
			reject(other.sign(t, typ, s.claims(typ)))
			reject(key.sign(t, "at+jwt", s.claims(typ)))
			if typ == "JWT" {
				reject(key.sign(t, "logout+jwt", s.claims("logout+jwt")))
			} else {
				reject(key.sign(t, "JWT", s.claims("JWT")))
			}
			reject("malformed")
			zeroTime := s.claims(typ)
			zeroTime["iat"] = 0
			reject(key.sign(t, typ, zeroTime))
			wrongName := s.claims(typ)
			if typ == "JWT" {
				wrongName["SUB"] = wrongName["sub"]
				delete(wrongName, "sub")
			} else {
				wrongName["SID"] = wrongName["sid"]
				delete(wrongName, "sid")
			}
			reject(key.sign(t, typ, wrongName))
			for _, name := range []string{"iat", "exp", "iss", "aud", "sid"} {
				c := s.claims(typ)
				delete(c, name)
				reject(key.sign(t, typ, c))
			}
			for name, value := range map[string]any{
				"iss": s.cfg.Issuer + "/another", "aud": []string{"web", "other"}, "azp": "other",
				"iat": s.clock.Load() + 1, "exp": s.clock.Load(), "nbf": s.clock.Load() + 1, "sid": " ", "sub": "",
			} {
				c := s.claims(typ)
				c[name] = value
				reject(key.sign(t, typ, c))
			}
		})
	}
}

func TestVerifyLogoutRequiresEventAndSessionAndForbidsNonce(t *testing.T) {
	s := newOIDCKeySource(t)
	key := newOIDCSigningKey(t, "key")
	s.publish(key.public)
	trust := s.trust(t)
	check := func(c jwt.MapClaims, want error) {
		t.Helper()
		id, err := VerifyLogout(t.Context(), trust, key.sign(t, "logout+jwt", c), "web")
		if !errors.Is(err, want) {
			t.Fatalf("logout = %v, want %v", err, want)
		}
		if want == nil && (id.SID != "session" || id.Subject != "") {
			t.Fatal("logout did not preserve the session-only identity")
		}
	}
	c := s.claims("logout+jwt")
	delete(c, "sub")
	check(c, nil)
	for _, name := range []string{"events", "jti", "sid"} {
		c := s.claims("logout+jwt")
		delete(c, name)
		check(c, identity.ErrInvalid)
	}
	for name, value := range map[string]any{
		"nonce": nil, "jti": " ", "sub": nil,
		"events": map[string]any{"http://schemas.openid.net/event/backchannel-logout": nil},
	} {
		c := s.claims("logout+jwt")
		c[name] = value
		check(c, identity.ErrInvalid)
	}
	for _, nonceVal := range []any{"", "value"} {
		c := s.claims("logout+jwt")
		c["nonce"] = nonceVal
		check(c, identity.ErrInvalid)
	}
}

func TestVerifyOIDCFailsClosedOnZeroTrustAndRotatesKeys(t *testing.T) {
	var zero identity.Trust
	for _, trust := range []*identity.Trust{nil, &zero} {
		if _, err := VerifyID(t.Context(), trust, "a.b.c", "web", "nonce", "access", false); !errors.Is(err, identity.ErrUnavailable) {
			t.Fatalf("VerifyID zero/nil trust = %v, want ErrUnavailable", err)
		}
		if _, err := VerifyLogout(t.Context(), trust, "a.b.c", "web"); !errors.Is(err, identity.ErrUnavailable) {
			t.Fatalf("VerifyLogout zero/nil trust = %v, want ErrUnavailable", err)
		}
	}

	s := newOIDCKeySource(t)
	trust := s.trust(t)
	k1, k2 := newOIDCSigningKey(t, "first"), newOIDCSigningKey(t, "second")
	if _, err := VerifyID(t.Context(), trust, k1.sign(t, "JWT", s.claims("JWT")), "web", "nonce", "access", false); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("cold outage VerifyID = %v, want ErrUnavailable", err)
	}
	if _, err := VerifyLogout(t.Context(), trust, k1.sign(t, "logout+jwt", s.claims("logout+jwt")), "web"); !errors.Is(err, identity.ErrRefreshLimited) {
		t.Fatalf("rate-limited outage VerifyLogout = %v, want ErrRefreshLimited", err)
	}

	check := func(k oidcSigningKey, want error) {
		t.Helper()
		id, idErr := VerifyID(t.Context(), trust, k.sign(t, "JWT", s.claims("JWT")), "web", "nonce", "access", false)
		refresh, refreshErr := VerifyID(t.Context(), trust, k.sign(t, "JWT", s.claims("JWT")), "web", "nonce", "access", true)
		logout, logoutErr := VerifyLogout(t.Context(), trust, k.sign(t, "logout+jwt", s.claims("logout+jwt")), "web")
		for name, err := range map[string]error{"id": idErr, "refresh": refreshErr, "logout": logoutErr} {
			if !errors.Is(err, want) {
				t.Fatalf("%s %s = %v, want %v", name, k.public.KID, err, want)
			}
		}
		if want == nil && (id != refresh || id != logout || id.Issuer != s.cfg.Issuer || id.Subject != "user" || id.SID != "session") {
			t.Fatal("OIDC profiles disagree on verified identity")
		}
	}
	s.publish(k1.public)
	s.clock.Add(60)
	check(k1, nil)
	check(k2, identity.ErrInvalid)
	s.publish(k1.public, k2.public)
	s.clock.Add(60)
	check(k1, nil)
	check(k2, nil)
	s.publish(k2.public)
	s.clock.Add(60)
	check(k1, identity.ErrInvalid)
	check(k2, nil)
}
