package identity_test

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"testing"

	"github.com/golang-jwt/jwt/v5"

	"example.com/backend/internal/platform/identity/bearer"
)

func TestVerifyIDBindsLoginAndRefreshedTokens(t *testing.T) {
	s := newKeySource(t)
	key := newSigningKey(t, "key")
	s.publish(key.public)
	trust := s.trust(t)
	c := s.claims("JWT")
	c["azp"] = "web"
	digest := sha256.Sum256([]byte("access"))
	c["at_hash"] = base64.RawURLEncoding.EncodeToString(digest[:len(digest)/2])
	check := func(refresh bool, nonce, access string, want error) {
		t.Helper()
		bind := identity.IDBinding{ClientID: "web", Nonce: nonce, AccessToken: access}
		var id identity.Principal
		var err error
		if refresh {
			id, err = trust.VerifyRefreshID(t.Context(), key.sign(t, "JWT", c), bind)
		} else {
			id, err = trust.VerifyLoginID(t.Context(), key.sign(t, "JWT", c), bind)
		}
		if !errors.Is(err, want) || (want == nil && id.Subject != "user") || (want != nil && id != (identity.Principal{})) {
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
		if _, err := trust.VerifyLoginID(t.Context(), key.sign(t, "JWT", bad), identity.IDBinding{ClientID: "web", Nonce: "nonce", AccessToken: "access"}); !errors.Is(err, identity.ErrInvalid) {
			t.Fatalf("at_hash=%v returned %v, want ErrInvalid", badHash, err)
		}
	}
	emptyNonce := s.claims("JWT")
	emptyNonce["nonce"] = ""
	if _, err := trust.VerifyLoginID(t.Context(), key.sign(t, "JWT", emptyNonce), identity.IDBinding{ClientID: "web", Nonce: "", AccessToken: "access"}); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("empty nonce returned %v, want ErrInvalid", err)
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
	s := newKeySource(t)
	key := newSigningKey(t, "key")
	other := newSigningKey(t, "key")
	s.publish(key.public)
	trust := s.trust(t)
	for _, typ := range []string{"JWT", "logout+jwt"} {
		t.Run(typ, func(t *testing.T) {
			reject := func(raw string) {
				t.Helper()
				var id identity.Principal
				var err error
				if typ == "JWT" {
					id, err = trust.VerifyLoginID(t.Context(), raw, identity.IDBinding{ClientID: "web", Nonce: "nonce", AccessToken: "access"})
				} else {
					id, err = trust.VerifyLogout(t.Context(), raw, "web")
				}
				if !errors.Is(err, identity.ErrInvalid) || id != (identity.Principal{}) {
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
	s := newKeySource(t)
	key := newSigningKey(t, "key")
	s.publish(key.public)
	trust := s.trust(t)
	check := func(c jwt.MapClaims, want error) {
		t.Helper()
		id, err := trust.VerifyLogout(t.Context(), key.sign(t, "logout+jwt", c), "web")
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
	bind := identity.IDBinding{ClientID: "web", Nonce: "nonce", AccessToken: "access"}
	for _, trust := range []*identity.Trust{nil, &zero} {
		if _, err := trust.VerifyLoginID(t.Context(), "a.b.c", bind); !errors.Is(err, identity.ErrUnavailable) {
			t.Fatalf("VerifyLoginID zero/nil trust = %v, want ErrUnavailable", err)
		}
		if _, err := trust.VerifyRefreshID(t.Context(), "a.b.c", bind); !errors.Is(err, identity.ErrUnavailable) {
			t.Fatalf("VerifyRefreshID zero/nil trust = %v, want ErrUnavailable", err)
		}
		if _, err := trust.VerifyLogout(t.Context(), "a.b.c", "web"); !errors.Is(err, identity.ErrUnavailable) {
			t.Fatalf("VerifyLogout zero/nil trust = %v, want ErrUnavailable", err)
		}
	}

	s := newKeySource(t)
	trust := s.trust(t)
	k1, k2 := newSigningKey(t, "first"), newSigningKey(t, "second")
	if _, err := trust.VerifyLoginID(t.Context(), k1.sign(t, "JWT", s.claims("JWT")), bind); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("cold outage VerifyLoginID = %v, want ErrUnavailable", err)
	}
	if _, err := trust.VerifyLogout(t.Context(), k1.sign(t, "logout+jwt", s.claims("logout+jwt")), "web"); !errors.Is(err, identity.ErrRefreshLimited) {
		t.Fatalf("rate-limited outage VerifyLogout = %v, want ErrRefreshLimited", err)
	}

	check := func(k signingKey, want error) {
		t.Helper()
		id, idErr := trust.VerifyLoginID(t.Context(), k.sign(t, "JWT", s.claims("JWT")), bind)
		refresh, refreshErr := trust.VerifyRefreshID(t.Context(), k.sign(t, "JWT", s.claims("JWT")), bind)
		logout, logoutErr := trust.VerifyLogout(t.Context(), k.sign(t, "logout+jwt", s.claims("logout+jwt")), "web")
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
