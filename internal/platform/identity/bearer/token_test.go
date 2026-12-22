package identity_test

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"

	"github.com/golang-jwt/jwt/v5"

	"example.com/backend/internal/platform/identity/bearer"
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
		if _, err := trust.Access(t.Context(), message+"."+encode(sig), identity.Profile{ClientID: "web", Audience: "api"}); !errors.Is(err, identity.ErrInvalid) {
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

func TestAccessDistinguishesExpiredFromInvalid(t *testing.T) {
	s := newKeySource(t)
	key := newSigningKey(t, "key")
	s.publish(key.public)
	trust := s.trust(t)
	p := identity.Profile{ClientID: "web", Audience: "api"}

	for name, mutate := range map[string]func(jwt.MapClaims){
		"wrong_iss":     func(c jwt.MapClaims) { c["iss"] = s.cfg.Issuer + "/other" },
		"wrong_aud":     func(c jwt.MapClaims) { c["aud"] = "other" },
		"multi_aud":     func(c jwt.MapClaims) { c["aud"] = []string{"api", "other"} },
		"missing_iat":   func(c jwt.MapClaims) { delete(c, "iat") },
		"zero_iat":      func(c jwt.MapClaims) { c["iat"] = 0 },
		"future_iat":    func(c jwt.MapClaims) { c["iat"] = s.clock.Load() + 10 },
		"future_nbf":    func(c jwt.MapClaims) { c["nbf"] = s.clock.Load() + 10 },
		"null_nbf":      func(c jwt.MapClaims) { c["nbf"] = nil },
		"wrong_client":  func(c jwt.MapClaims) { c["client_id"] = "other" },
		"wrong_azp":     func(c jwt.MapClaims) { c["azp"] = "other" },
		"invalid_sub":   func(c jwt.MapClaims) { c["sub"] = " " },
		"invalid_scope": func(c jwt.MapClaims) { c["scope"] = "read\twrite" },
	} {
		t.Run("access_"+name, func(t *testing.T) {
			c := s.claims("at+jwt")
			c["exp"] = s.clock.Load()
			mutate(c)
			if _, err := trust.Access(t.Context(), key.sign(t, "at+jwt", c), p); !errors.Is(err, identity.ErrInvalid) {
				t.Fatalf("expired+%s Access = %v, want ErrInvalid", name, err)
			}
		})
	}
}

func TestDelegatedAccessEnforcesAZPSIDAndAudience(t *testing.T) {
	s := newKeySource(t)
	key := newSigningKey(t, "key")
	s.publish(key.public)
	trust := s.trust(t)
	p := identity.DelegatedProfile{DelegatorClientID: "portal-api", Audience: "invitations-rpc"}

	validClaims := func() jwt.MapClaims {
		c := s.claims("at+jwt")
		c["aud"] = "invitations-rpc"
		c["client_id"] = "portal-api"
		c["azp"] = "portal-api"
		c["sid"] = "user-session"
		return c
	}

	got, err := trust.DelegatedAccess(t.Context(), key.sign(t, "at+jwt", validClaims()), p)
	if err != nil || got.Subject != "user" || got.ClientID != "portal-api" || got.SID != "user-session" || !got.HasScope("create") {
		t.Fatalf("valid delegated access = %+v, %v", got, err)
	}

	for _, badProfile := range []identity.DelegatedProfile{{}, {Audience: "invitations-rpc"}, {DelegatorClientID: "portal-api"}, {DelegatorClientID: " ", Audience: "invitations-rpc"}} {
		if _, err := trust.DelegatedAccess(t.Context(), key.sign(t, "at+jwt", validClaims()), badProfile); !errors.Is(err, identity.ErrInvalid) {
			t.Fatalf("accepted invalid profile %+v: %v", badProfile, err)
		}
	}

	for name, mutate := range map[string]func(jwt.MapClaims){
		"missing_azp":     func(c jwt.MapClaims) { delete(c, "azp") },
		"wrong_azp":       func(c jwt.MapClaims) { c["azp"] = "other-api" },
		"wrong_client_id": func(c jwt.MapClaims) { c["client_id"] = "other-api" },
		"missing_sid":     func(c jwt.MapClaims) { delete(c, "sid") },
		"blank_sid":       func(c jwt.MapClaims) { c["sid"] = " " },
		"wrong_aud":       func(c jwt.MapClaims) { c["aud"] = "portal-api" },
		"multi_aud":       func(c jwt.MapClaims) { c["aud"] = []string{"invitations-rpc", "booking-rpc"} },
		"wrong_iss":       func(c jwt.MapClaims) { c["iss"] = s.cfg.Issuer + "/other" },
		"invalid_scope":   func(c jwt.MapClaims) { c["scope"] = "read\tcreate" },
		"missing_jti":     func(c jwt.MapClaims) { delete(c, "jti") },
		"missing_sub":     func(c jwt.MapClaims) { delete(c, "sub") },
		"blank_sub":       func(c jwt.MapClaims) { c["sub"] = " " },
	} {
		t.Run(name, func(t *testing.T) {
			c := validClaims()
			mutate(c)
			if a, err := trust.DelegatedAccess(t.Context(), key.sign(t, "at+jwt", c), p); !errors.Is(err, identity.ErrInvalid) || a != (identity.Access{}) {
				t.Fatalf("%s = %+v, %v, want ErrInvalid", name, a, err)
			}
			c["exp"] = s.clock.Load()
			if _, err := trust.DelegatedAccess(t.Context(), key.sign(t, "at+jwt", c), p); !errors.Is(err, identity.ErrInvalid) {
				t.Fatalf("expired+%s = %v, want ErrInvalid", name, err)
			}
		})
	}

	expired := validClaims()
	expired["exp"] = s.clock.Load()
	if a, err := trust.DelegatedAccess(t.Context(), key.sign(t, "at+jwt", expired), p); !errors.Is(err, identity.ErrExpired) || a != (identity.Access{}) {
		t.Fatalf("expired delegated access = %+v, %v, want ErrExpired", a, err)
	}
	if _, err := trust.DelegatedAccess(t.Context(), key.sign(t, "JWT", validClaims()), p); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("accepted JWT typ as delegated access: %v", err)
	}
}
