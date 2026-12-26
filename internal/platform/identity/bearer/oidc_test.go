package identity_test

import (
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"errors"
	"net/http"
	"testing"
	"time"

	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
)

func TestVerifyLoginIDBindsNonceAtHashAndAlgorithms(t *testing.T) {
	t.Parallel()
	iss := bearertest.NewIssuer(t)
	rsaKey := bearertest.NewRSAKey(t, "rsa")
	ecKey := bearertest.NewECDSAKey(t, "ec")
	edKey := bearertest.NewEdDSAKey(t, "ed")
	iss.PublishKeys(rsaKey.Public, ecKey.Public, edKey.Public)
	trust := iss.Trust(t, func(c *identity.Config) { c.ClockSkew = 5 * time.Second })

	sha256AtHash := func(tok string) string {
		sum := sha256.Sum256([]byte(tok))
		return base64.RawURLEncoding.EncodeToString(sum[:len(sum)/2])
	}
	sha512AtHash := func(tok string) string {
		sum := sha512.Sum512([]byte(tok))
		return base64.RawURLEncoding.EncodeToString(sum[:len(sum)/2])
	}

	for _, tc := range []struct {
		name   string
		key    bearertest.Key
		typ    string
		atHash string
	}{
		{"rs256_jwt", rsaKey, "JWT", sha256AtHash("access")},
		{"rs256_no_typ", rsaKey, "", sha256AtHash("access")},
		{"es256", ecKey, "JWT", sha256AtHash("access")},
		{"eddsa", edKey, "JWT", sha512AtHash("access")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := iss.Claims("JWT")
			c["azp"] = "web"
			c["at_hash"] = tc.atHash
			id, err := trust.VerifyLoginID(t.Context(), tc.key.Sign(t, tc.typ, c), identity.IDBinding{
				ClientID: "web", Nonce: "nonce", AccessToken: "access",
			})
			if err != nil || id.Subject != "user" || id.SID != "session" || id.Issuer != iss.URL {
				t.Fatalf("%s VerifyLoginID = (%+v, %v)", tc.name, id, err)
			}
		})
	}

	c := iss.Claims("JWT")
	c["azp"] = "web"
	c["at_hash"] = sha256AtHash("access")
	check := func(nonce, access string, want error) {
		t.Helper()
		id, err := trust.VerifyLoginID(t.Context(), rsaKey.Sign(t, "JWT", c), identity.IDBinding{
			ClientID: "web", Nonce: nonce, AccessToken: access,
		})
		if !errors.Is(err, want) || (want == nil && id.Subject != "user") || (want != nil && id != (identity.Principal{})) {
			t.Fatalf("VerifyLoginID = (%+v, %v), want %v", id, err, want)
		}
	}
	check("nonce", "access", nil)
	check("different", "access", identity.ErrInvalid)
	check("nonce", "another-access", identity.ErrInvalid)
	check("nonce", "", identity.ErrInvalid)
	c["at_hash"] = sha256AtHash("")
	check("nonce", "", identity.ErrInvalid)
	c["at_hash"] = sha256AtHash("access")

	for _, badHash := range []any{nil, "", 123} {
		bad := iss.Claims("JWT")
		bad["at_hash"] = badHash
		if _, err := trust.VerifyLoginID(t.Context(), rsaKey.Sign(t, "JWT", bad), identity.IDBinding{
			ClientID: "web", Nonce: "nonce", AccessToken: "access",
		}); !errors.Is(err, identity.ErrInvalid) {
			t.Fatalf("at_hash=%v returned %v, want ErrInvalid", badHash, err)
		}
	}
	emptyNonce := iss.Claims("JWT")
	emptyNonce["nonce"] = ""
	if _, err := trust.VerifyLoginID(t.Context(), rsaKey.Sign(t, "JWT", emptyNonce), identity.IDBinding{
		ClientID: "web", Nonce: "", AccessToken: "access",
	}); !errors.Is(err, identity.ErrInvalid) {
		t.Fatalf("empty nonce returned %v, want ErrInvalid", err)
	}
	delete(c, "nonce")
	check("nonce", "access", identity.ErrInvalid)
}

func TestVerifyLoginIDAndLogoutRejectMisdirectedOrUnverifiedTokens(t *testing.T) {
	t.Parallel()
	iss := bearertest.NewIssuer(t)
	key := bearertest.NewRSAKey(t, "key")
	other := bearertest.NewRSAKey(t, "key")
	iss.PublishKeys(key.Public)
	trust := iss.Trust(t, func(c *identity.Config) { c.ClockSkew = 5 * time.Second })

	for _, typ := range []string{"JWT", "logout+jwt"} {
		t.Run(typ, func(t *testing.T) {
			t.Parallel()
			verify := func(raw string) (identity.Principal, error) {
				if typ == "JWT" {
					return trust.VerifyLoginID(t.Context(), raw, identity.IDBinding{ClientID: "web", Nonce: "nonce", AccessToken: "access"})
				}
				return trust.VerifyLogout(t.Context(), raw, "web")
			}
			reject := func(raw string) {
				t.Helper()
				id, err := verify(raw)
				if !errors.Is(err, identity.ErrInvalid) || errors.Is(err, identity.ErrExpired) || id != (identity.Principal{}) {
					t.Fatalf("expected plain ErrInvalid, got (%+v, %v)", id, err)
				}
			}
			withinSkew := iss.Claims(typ)
			withinSkew["exp"] = iss.Clock.Load() - 4
			withinSkew["iat"] = iss.Clock.Load() + 5
			withinSkew["nbf"] = iss.Clock.Load() + 5
			if id, err := verify(key.Sign(t, typ, withinSkew)); err != nil || id.SID != "session" {
				t.Fatalf("expected token within clock skew to pass, got (%+v, %v)", id, err)
			}
			reject(other.Sign(t, typ, iss.Claims(typ)))
			reject(key.Sign(t, "at+jwt", iss.Claims(typ)))
			if typ == "JWT" {
				reject(key.Sign(t, "logout+jwt", iss.Claims("logout+jwt")))
			} else {
				reject(key.Sign(t, "JWT", iss.Claims("JWT")))
			}
			reject("malformed")
			zeroTime := iss.Claims(typ)
			zeroTime["iat"] = 0
			reject(key.Sign(t, typ, zeroTime))
			wrongName := iss.Claims(typ)
			if typ == "JWT" {
				wrongName["SUB"] = wrongName["sub"]
				delete(wrongName, "sub")
			} else {
				wrongName["SID"] = wrongName["sid"]
				delete(wrongName, "sid")
			}
			reject(key.Sign(t, typ, wrongName))
			for _, name := range []string{"iat", "exp", "iss", "aud", "sid"} {
				c := iss.Claims(typ)
				delete(c, name)
				reject(key.Sign(t, typ, c))
			}
			for name, value := range map[string]any{
				"iss": iss.URL + "/another", "aud": []string{"web", "other"}, "azp": "other",
				"iat": iss.Clock.Load() + 10, "exp": iss.Clock.Load() - 5, "nbf": iss.Clock.Load() + 10, "sid": "session\u2003id", "sub": "",
			} {
				c := iss.Claims(typ)
				c[name] = value
				reject(key.Sign(t, typ, c))
			}
		})
	}
}

func TestVerifyLogoutRequiresEventAndSessionAndForbidsNonce(t *testing.T) {
	t.Parallel()
	iss := bearertest.NewIssuer(t)
	key := bearertest.NewRSAKey(t, "key")
	iss.PublishKeys(key.Public)
	trust := iss.Trust(t)
	check := func(c map[string]any, want error) {
		t.Helper()
		id, err := trust.VerifyLogout(t.Context(), key.Sign(t, "logout+jwt", c), "web")
		if !errors.Is(err, want) {
			t.Fatalf("logout = %v, want %v", err, want)
		}
		if want == nil && (id.SID != "session" || id.Subject != "") {
			t.Fatal("logout did not preserve the session-only identity")
		}
	}
	c := iss.Claims("logout+jwt")
	delete(c, "sub")
	check(c, nil)
	for _, name := range []string{"events", "jti", "sid"} {
		c := iss.Claims("logout+jwt")
		delete(c, name)
		check(c, identity.ErrInvalid)
	}
	for name, value := range map[string]any{
		"nonce": nil, "jti": " ", "sub": nil,
		"events": map[string]any{"http://schemas.openid.net/event/backchannel-logout": nil},
	} {
		c := iss.Claims("logout+jwt")
		c[name] = value
		check(c, identity.ErrInvalid)
	}
	for _, nonceVal := range []any{"", "value"} {
		c := iss.Claims("logout+jwt")
		c["nonce"] = nonceVal
		check(c, identity.ErrInvalid)
	}
}

func TestVerifyPreservesUnavailableOnJWKSOutageAndZeroTrust(t *testing.T) {
	t.Parallel()
	iss := bearertest.NewIssuer(t)
	key := bearertest.NewRSAKey(t, "key")
	iss.SetCertsHandler(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	trust := iss.Trust(t)
	if _, err := trust.VerifyLoginID(t.Context(), key.Sign(t, "JWT", iss.Claims("JWT")), identity.IDBinding{
		ClientID: "web", Nonce: "nonce", AccessToken: "access",
	}); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("VerifyLoginID during JWKS outage = %v, want ErrUnavailable", err)
	}
	if _, err := trust.VerifyLogout(t.Context(), key.Sign(t, "logout+jwt", iss.Claims("logout+jwt")), "web"); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("VerifyLogout during JWKS outage = %v, want ErrUnavailable", err)
	}
	var zero identity.Trust
	for _, tr := range []*identity.Trust{nil, &zero} {
		if _, err := tr.VerifyLoginID(t.Context(), "a.b.c", identity.IDBinding{ClientID: "web", Nonce: "nonce"}); !errors.Is(err, identity.ErrUnavailable) {
			t.Fatalf("VerifyLoginID(uninit) = %v, want ErrUnavailable", err)
		}
		if _, err := tr.VerifyLogout(t.Context(), "a.b.c", "web"); !errors.Is(err, identity.ErrUnavailable) {
			t.Fatalf("VerifyLogout(uninit) = %v, want ErrUnavailable", err)
		}
	}
}
