package identity_test

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"

	"github.com/golang-jwt/jwt/v5"

	"example.com/backend/internal/platform/identity"
)

func TestAccessRejectsAmbiguousSignedFields(t *testing.T) {
	s := newKeySource(t)
	key := newSigningKey(t, "key")
	s.publish(key.public)
	trust := s.trust(t)
	c, err := json.Marshal(s.claims("at+jwt"))
	if err != nil {
		t.Fatal(err)
	}
	const header = `{"typ":"at+jwt","kid":"key","alg":"RS256"}`
	for _, tt := range []struct {
		header, claims string
	}{
		{`{"typ":"JWT",` + header[1:], string(c)},
		{header, `{"sub":"other",` + string(c[1:])},
		{`{"jwk":{},` + header[1:], string(c)},
		{`{"crit":["b64"],` + header[1:], string(c)},
	} {
		encode := base64.RawURLEncoding.EncodeToString
		message := encode([]byte(tt.header)) + "." + encode([]byte(tt.claims))
		sig, err := jwt.SigningMethodRS256.Sign(message, key.private)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := trust.Access(t.Context(), message+"."+encode(sig), identity.Profile{ClientID: "web", Audience: "api"}); err != identity.ErrInvalid {
			t.Errorf("ambiguous token accepted, error %v", err)
		}
	}
	if s.requests.Load() != 0 {
		t.Error("ambiguous fields triggered key resolution")
	}
}

func TestIDBindsLoginAndRefreshedTokens(t *testing.T) {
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
		id, err := trust.ID(t.Context(), key.sign(t, "JWT", c), "web", nonce, access, refresh)
		if !errors.Is(err, want) || (want == nil && id.Subject != "user") || (want != nil && id != (identity.Identity{})) {
			t.Fatalf("refresh %t, verified identity %t, error %v, want %v", refresh, id.Subject != "", err, want)
		}
	}
	for _, refresh := range []bool{false, true} {
		check(refresh, "nonce", "access", nil)
		check(refresh, "different", "access", identity.ErrInvalid)
		check(refresh, "nonce", "another-access", identity.ErrInvalid)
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

func TestIDAndLogoutRejectMisdirectedOrUnverifiedTokens(t *testing.T) {
	s := newKeySource(t)
	key := newSigningKey(t, "key")
	other := newSigningKey(t, "key")
	s.publish(key.public)
	trust := s.trust(t)
	for _, typ := range []string{"JWT", "logout+jwt"} {
		t.Run(typ, func(t *testing.T) {
			reject := func(raw string) {
				t.Helper()
				var id identity.Identity
				var err error
				if typ == "JWT" {
					id, err = trust.ID(t.Context(), raw, "web", "nonce", "access", false)
				} else {
					id, err = trust.Logout(t.Context(), raw, "web")
				}
				if err != identity.ErrInvalid || id != (identity.Identity{}) {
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

func TestLogoutRequiresEventAndSessionAndForbidsNonce(t *testing.T) {
	s := newKeySource(t)
	key := newSigningKey(t, "key")
	s.publish(key.public)
	trust := s.trust(t)
	check := func(c jwt.MapClaims, want error) {
		t.Helper()
		id, err := trust.Logout(t.Context(), key.sign(t, "logout+jwt", c), "web")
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
}

func TestAccessChecksClientTimeAndScopeSyntax(t *testing.T) {
	s := newKeySource(t)
	key := newSigningKey(t, "key")
	s.publish(key.public)
	trust := s.trust(t)
	p := identity.Profile{ClientID: "web", Audience: "api"}
	check := func(c jwt.MapClaims, want error) identity.Access {
		t.Helper()
		a, err := trust.Access(t.Context(), key.sign(t, "at+jwt", c), p)
		if !errors.Is(err, want) || (want != nil && a != (identity.Access{})) {
			t.Fatalf("access = %v, want %v", err, want)
		}
		return a
	}
	for name, value := range map[string]any{
		"client_id": "another", "azp": "another", "scope": "read\tcreate", "sub": " ", "iat": s.clock.Load() + 1,
		"jti": " ", "nbf": nil, "aud": []string{"api", "api"},
	} {
		c := s.claims("at+jwt")
		c[name] = value
		check(c, identity.ErrInvalid)
	}
	c := s.claims("at+jwt")
	c["iat"] = 0
	check(c, identity.ErrInvalid)
	c = s.claims("at+jwt")
	delete(c, "scope")
	delete(c, "sid")
	a := check(c, nil)
	if a.HasScope("") || a.HasScope("create") || a.Subject != "user" || a.ExpiresAt.Unix() != s.clock.Load()+600 {
		t.Fatal("wrong claims for a token without scopes")
	}
	c["exp"] = s.clock.Load()
	check(c, identity.ErrExpired)
}
