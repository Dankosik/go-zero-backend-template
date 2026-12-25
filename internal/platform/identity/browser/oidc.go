package browser

import (
	"context"
	"crypto/subtle"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"math"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	jose "github.com/go-jose/go-jose/v4"

	identity "example.com/backend/internal/platform/identity/bearer"
)

const backchannelLogoutEvent = "http://schemas.openid.net/event/backchannel-logout"

// Principal identifies a verified OIDC subject and session from an ID or logout token.
type Principal struct {
	Issuer  string
	Subject string
	SID     string
}

// IDBinding binds a login ID token to the client, nonce, and access token from the callback.
type IDBinding struct {
	ClientID    string
	Nonce       string
	AccessToken string
}

type keySetAdapter struct {
	trust   *identity.Trust
	payload []byte
	err     error
}

func (a *keySetAdapter) VerifySignature(ctx context.Context, raw string) ([]byte, error) {
	a.payload, a.err = a.trust.VerifySignature(ctx, raw)
	return a.payload, a.err
}

type oidcClaims struct {
	Iss    string                    `json:"iss"`
	Sub    jsontext.Value            `json:"sub"`
	Aud    jsontext.Value            `json:"aud"`
	AZP    jsontext.Value            `json:"azp"`
	Exp    jsontext.Value            `json:"exp"`
	IAT    jsontext.Value            `json:"iat"`
	NBF    jsontext.Value            `json:"nbf"`
	SID    jsontext.Value            `json:"sid"`
	JTI    jsontext.Value            `json:"jti"`
	Nonce  jsontext.Value            `json:"nonce"`
	AtHash jsontext.Value            `json:"at_hash"`
	Events map[string]jsontext.Value `json:"events"`
}

// VerifyLoginID verifies an OIDC login ID token using go-oidc and enforces nonce, at_hash,
// exact audience, unique JSON fields, and Trust ClockSkew bounds.
func VerifyLoginID(ctx context.Context, trust *identity.Trust, raw string, want IDBinding) (Principal, error) {
	if trust == nil || trust.Issuer() == "" {
		return Principal{}, identity.ErrUnavailable
	}
	if !validName(want.ClientID) || want.Nonce == "" || !identity.UniqueJWTFields(raw) {
		return Principal{}, identity.ErrInvalid
	}
	if typ, ok := jwsType(raw, trust.AllowedAlgs()); !ok || (typ != "" && typ != "JWT") {
		return Principal{}, identity.ErrInvalid
	}
	adapter := &keySetAdapter{trust: trust}
	tok, err := oidc.NewVerifier(trust.Issuer(), adapter, &oidc.Config{
		ClientID: want.ClientID, SupportedSigningAlgs: trust.AllowedAlgs(), SkipExpiryCheck: true,
	}).Verify(ctx, raw)
	if err != nil {
		return Principal{}, verifyErr(adapter.err)
	}
	c, ok := parseOIDCClaims(adapter.payload, trust, want.ClientID)
	if !ok || len(tok.Audience) != 1 || tok.Audience[0] != want.ClientID {
		return Principal{}, identity.ErrInvalid
	}
	sub, okSub := jsonString(c.Sub)
	sid, okSID := jsonString(c.SID)
	nonce, okNonce := jsonString(c.Nonce)
	if !okSub || !okSID || !okNonce || !validName(sub) || !validName(sid) ||
		subtle.ConstantTimeCompare([]byte(nonce), []byte(want.Nonce)) != 1 {
		return Principal{}, identity.ErrInvalid
	}
	if len(c.AtHash) > 0 {
		if atHash, ok := jsonString(c.AtHash); !ok || atHash == "" || want.AccessToken == "" || tok.VerifyAccessToken(want.AccessToken) != nil {
			return Principal{}, identity.ErrInvalid
		}
	}
	return Principal{Issuer: trust.Issuer(), Subject: sub, SID: sid}, nil
}

// VerifyLogout verifies an OIDC Back-Channel Logout token (typ == "logout+jwt"),
// enforcing jti, sid, backchannel-logout event, and absence of nonce.
func VerifyLogout(ctx context.Context, trust *identity.Trust, raw, clientID string) (Principal, error) {
	if trust == nil || trust.Issuer() == "" {
		return Principal{}, identity.ErrUnavailable
	}
	if !validName(clientID) || !identity.UniqueJWTFields(raw) {
		return Principal{}, identity.ErrInvalid
	}
	if typ, ok := jwsType(raw, trust.AllowedAlgs()); !ok || typ != "logout+jwt" {
		return Principal{}, identity.ErrInvalid
	}
	payload, err := trust.VerifySignature(ctx, raw)
	if err != nil {
		return Principal{}, err
	}
	c, ok := parseOIDCClaims(payload, trust, clientID)
	if !ok || len(c.Nonce) > 0 {
		return Principal{}, identity.ErrInvalid
	}
	jti, okJTI := jsonString(c.JTI)
	sid, okSID := jsonString(c.SID)
	if !okJTI || !okSID || !validName(jti) || !validName(sid) {
		return Principal{}, identity.ErrInvalid
	}
	var sub string
	if len(c.Sub) > 0 {
		if sub, ok = jsonString(c.Sub); !ok || !validName(sub) {
			return Principal{}, identity.ErrInvalid
		}
	}
	if ev, ok := c.Events[backchannelLogoutEvent]; !ok || ev.Kind() != '{' {
		return Principal{}, identity.ErrInvalid
	}
	return Principal{Issuer: trust.Issuer(), Subject: sub, SID: sid}, nil
}

func parseOIDCClaims(payload []byte, trust *identity.Trust, clientID string) (oidcClaims, bool) {
	var c oidcClaims
	if json.Unmarshal(payload, &c) != nil || c.Iss != trust.Issuer() || !exactAudience(c.Aud, clientID) {
		return oidcClaims{}, false
	}
	if len(c.AZP) > 0 {
		if azp, ok := jsonString(c.AZP); !ok || azp != clientID {
			return oidcClaims{}, false
		}
	}
	now, skew := trust.Now(), trust.ClockSkew()
	exp, okExp := jsonTime(c.Exp)
	iat, okIAT := jsonTime(c.IAT)
	if !okExp || !okIAT || iat.Unix() <= 0 || now.Add(skew).Before(iat) || !now.Before(exp.Add(skew)) {
		return oidcClaims{}, false
	}
	if len(c.NBF) > 0 {
		if nbf, ok := jsonTime(c.NBF); !ok || now.Add(skew).Before(nbf) {
			return oidcClaims{}, false
		}
	}
	return c, true
}

func verifyErr(underlying error) error {
	if errors.Is(underlying, identity.ErrUnavailable) || errors.Is(underlying, context.Canceled) || errors.Is(underlying, context.DeadlineExceeded) {
		return underlying
	}
	return identity.ErrInvalid
}

func jwsType(raw string, allowed []string) (string, bool) {
	algs := make([]jose.SignatureAlgorithm, len(allowed))
	for i, a := range allowed {
		algs[i] = jose.SignatureAlgorithm(a)
	}
	jws, err := jose.ParseSignedCompact(raw, algs)
	if err != nil || len(jws.Signatures) != 1 {
		return "", false
	}
	rawTyp, present := jws.Signatures[0].Header.ExtraHeaders[jose.HeaderType]
	if !present {
		return "", true
	}
	typ, ok := rawTyp.(string)
	return typ, ok
}

func jsonString(raw jsontext.Value) (string, bool) {
	if len(raw) == 0 || raw.Kind() != '"' {
		return "", false
	}
	var s string
	return s, json.Unmarshal(raw, &s) == nil
}

func exactAudience(raw jsontext.Value, want string) bool {
	if s, ok := jsonString(raw); ok {
		return s == want
	}
	var list []string
	return len(raw) > 0 && raw.Kind() == '[' && json.Unmarshal(raw, &list) == nil && len(list) == 1 && list[0] == want
}

func jsonTime(raw jsontext.Value) (time.Time, bool) {
	var n float64
	if len(raw) == 0 || raw.Kind() != '0' || json.Unmarshal(raw, &n) != nil || math.IsNaN(n) || math.IsInf(n, 0) {
		return time.Time{}, false
	}
	sec, frac := math.Modf(n)
	return time.Unix(int64(sec), int64(math.Round(frac*1e9))), true
}
