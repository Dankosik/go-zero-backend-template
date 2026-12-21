package identity_test

import (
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

func TestVerifyAndAccessDistinguishExpiredFromInvalid(t *testing.T) {
	s := newKeySource(t)
	key := newSigningKey(t, "key")
	s.publish(key.public)
	trust := s.trust(t)
	p := identity.Profile{ClientID: "web", Audience: "api"}

	if _, err := trust.Verify(t.Context(), key.sign(t, "JWT", s.claims("JWT")), "", "web"); err != identity.ErrInvalid {
		t.Fatalf("empty typ = %v, want ErrInvalid", err)
	}
	if _, err := trust.Verify(t.Context(), key.sign(t, "JWT", s.claims("JWT")), "JWT", " "); err != identity.ErrInvalid {
		t.Fatalf("blank audience = %v, want ErrInvalid", err)
	}

	expired := s.claims("JWT")
	expired["exp"] = s.clock.Load()
	if claims, err := trust.Verify(t.Context(), key.sign(t, "JWT", expired), "JWT", "web"); err != identity.ErrExpired || claims != nil {
		t.Fatalf("expired Verify = (%v, %v), want (nil, ErrExpired)", claims, err)
	}

	for name, mutate := range map[string]func(jwt.MapClaims){
		"wrong_iss":   func(c jwt.MapClaims) { c["iss"] = s.cfg.Issuer + "/other" },
		"wrong_aud":   func(c jwt.MapClaims) { c["aud"] = "other" },
		"multi_aud":   func(c jwt.MapClaims) { c["aud"] = []string{"web", "other"} },
		"missing_iat": func(c jwt.MapClaims) { delete(c, "iat") },
		"zero_iat":    func(c jwt.MapClaims) { c["iat"] = 0 },
		"future_iat":  func(c jwt.MapClaims) { c["iat"] = s.clock.Load() + 10 },
		"future_nbf":  func(c jwt.MapClaims) { c["nbf"] = s.clock.Load() + 10 },
		"null_nbf":    func(c jwt.MapClaims) { c["nbf"] = nil },
	} {
		t.Run("verify_"+name, func(t *testing.T) {
			c := s.claims("JWT")
			c["exp"] = s.clock.Load()
			mutate(c)
			if claims, err := trust.Verify(t.Context(), key.sign(t, "JWT", c), "JWT", "web"); err != identity.ErrInvalid || claims != nil {
				t.Fatalf("expired+%s Verify = (%v, %v), want (nil, ErrInvalid)", name, claims, err)
			}
		})
	}

	for name, mutate := range map[string]func(jwt.MapClaims){
		"wrong_client":  func(c jwt.MapClaims) { c["client_id"] = "other" },
		"wrong_azp":     func(c jwt.MapClaims) { c["azp"] = "other" },
		"invalid_sub":   func(c jwt.MapClaims) { c["sub"] = " " },
		"invalid_scope": func(c jwt.MapClaims) { c["scope"] = "read\twrite" },
	} {
		t.Run("access_"+name, func(t *testing.T) {
			c := s.claims("at+jwt")
			c["exp"] = s.clock.Load()
			mutate(c)
			if _, err := trust.Access(t.Context(), key.sign(t, "at+jwt", c), p); err != identity.ErrInvalid {
				t.Fatalf("expired+%s Access = %v, want ErrInvalid", name, err)
			}
		})
	}
}
