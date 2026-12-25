package identity

import (
	"context"
	"crypto/subtle"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strings"
	"unicode"

	"github.com/coreos/go-oidc/v3/oidc"
	jose "github.com/go-jose/go-jose/v4"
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

type verifiedPayloadKeySet []byte

func (p verifiedPayloadKeySet) VerifySignature(context.Context, string) ([]byte, error) {
	return p, nil
}

// VerifyLoginID verifies an OIDC login ID token using go-oidc and enforces nonce, at_hash,
// exact audience, unique JSON fields, and Trust ClockSkew bounds.
func (t *Trust) VerifyLoginID(ctx context.Context, raw string, want IDBinding) (Principal, error) {
	if t == nil || t.ctx == nil || len(t.allowedAlgs) == 0 {
		return Principal{}, ErrUnavailable
	}
	if !strictOIDCName(want.ClientID) || want.Nonce == "" {
		return Principal{}, ErrInvalid
	}
	jws, hdr, err := parseJWS(raw, t.allowedAlgs)
	if err != nil {
		return Principal{}, ErrInvalid
	}
	if rawTyp, present := hdr.ExtraHeaders[jose.HeaderType]; present {
		typ, ok := rawTyp.(string)
		if !ok || (typ != "" && typ != "JWT") {
			return Principal{}, ErrInvalid
		}
	}
	payload, err := t.verifySignedPayload(ctx, jws, hdr)
	if err != nil {
		return Principal{}, err
	}
	// SkipExpiryCheck is set because parseOIDCClaims enforces exp, iat, and nbf
	// against t.cfg.Now() with t.cfg.ClockSkew leeway.
	tok, err := oidc.NewVerifier(t.cfg.Issuer, verifiedPayloadKeySet(payload), &oidc.Config{
		ClientID:             want.ClientID,
		SupportedSigningAlgs: t.allowedStrings,
		SkipExpiryCheck:      true,
	}).Verify(ctx, raw)
	if err != nil || len(tok.Audience) != 1 || tok.Audience[0] != want.ClientID {
		return Principal{}, ErrInvalid
	}
	claims, ok := t.parseOIDCClaims(payload, want.ClientID)
	if !ok {
		return Principal{}, ErrInvalid
	}
	sub, okSub := stringClaim(claims, "sub")
	sid, okSID := stringClaim(claims, "sid")
	nonce, okNonce := stringClaim(claims, "nonce")
	if !okSub || !okSID || !okNonce || !strictOIDCName(sub) || !strictOIDCName(sid) ||
		subtle.ConstantTimeCompare([]byte(nonce), []byte(want.Nonce)) != 1 {
		return Principal{}, ErrInvalid
	}
	if _, hasAtHash := claims["at_hash"]; hasAtHash {
		if atHash, ok := stringClaim(claims, "at_hash"); !ok || atHash == "" || want.AccessToken == "" || tok.VerifyAccessToken(want.AccessToken) != nil {
			return Principal{}, ErrInvalid
		}
	}
	return Principal{Issuer: t.cfg.Issuer, Subject: sub, SID: sid}, nil
}

// VerifyLogout verifies an OIDC Back-Channel Logout token (typ == "logout+jwt"),
// enforcing jti, sid, backchannel-logout event, and absence of nonce.
func (t *Trust) VerifyLogout(ctx context.Context, raw, clientID string) (Principal, error) {
	if t == nil || t.ctx == nil || len(t.allowedAlgs) == 0 {
		return Principal{}, ErrUnavailable
	}
	if !strictOIDCName(clientID) {
		return Principal{}, ErrInvalid
	}
	jws, hdr, err := parseJWS(raw, t.allowedAlgs)
	if err != nil {
		return Principal{}, ErrInvalid
	}
	typ, _ := hdr.ExtraHeaders[jose.HeaderType].(string)
	if typ != "logout+jwt" {
		return Principal{}, ErrInvalid
	}
	payload, err := t.verifySignedPayload(ctx, jws, hdr)
	if err != nil {
		return Principal{}, err
	}
	claims, ok := t.parseOIDCClaims(payload, clientID)
	if !ok {
		return Principal{}, ErrInvalid
	}
	if _, hasNonce := claims["nonce"]; hasNonce {
		return Principal{}, ErrInvalid
	}
	jti, okJTI := stringClaim(claims, "jti")
	sid, okSID := stringClaim(claims, "sid")
	if !okJTI || !okSID || !strictOIDCName(jti) || !strictOIDCName(sid) {
		return Principal{}, ErrInvalid
	}
	var sub string
	if _, hasSub := claims["sub"]; hasSub {
		if sub, ok = stringClaim(claims, "sub"); !ok || !strictOIDCName(sub) {
			return Principal{}, ErrInvalid
		}
	}
	rawEvents, hasEvents := claims["events"]
	if !hasEvents || rawEvents.Kind() != '{' {
		return Principal{}, ErrInvalid
	}
	var events map[string]jsontext.Value
	if err := json.Unmarshal(rawEvents, &events); err != nil {
		return Principal{}, ErrInvalid
	}
	if ev, ok := events[backchannelLogoutEvent]; !ok || ev.Kind() != '{' {
		return Principal{}, ErrInvalid
	}
	return Principal{Issuer: t.cfg.Issuer, Subject: sub, SID: sid}, nil
}

func (t *Trust) parseOIDCClaims(payload []byte, clientID string) (map[string]jsontext.Value, bool) {
	var claims map[string]jsontext.Value
	if err := json.Unmarshal(payload, &claims); err != nil {
		return nil, false
	}
	iss, ok := stringClaim(claims, "iss")
	if !ok || iss != t.cfg.Issuer || !exactAudience(claims, clientID) {
		return nil, false
	}
	if _, hasAZP := claims["azp"]; hasAZP {
		if azp, ok := stringClaim(claims, "azp"); !ok || azp != clientID {
			return nil, false
		}
	}
	now, skew := t.cfg.Now(), t.cfg.ClockSkew
	exp, okExp := timeClaim(claims, "exp")
	iat, okIAT := timeClaim(claims, "iat")
	if !okExp || !okIAT || iat.Unix() <= 0 || now.Add(skew).Before(iat) || !now.Before(exp.Add(skew)) {
		return nil, false
	}
	if _, hasNBF := claims["nbf"]; hasNBF {
		if nbf, ok := timeClaim(claims, "nbf"); !ok || now.Add(skew).Before(nbf) {
			return nil, false
		}
	}
	return claims, true
}

func strictOIDCName(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool {
		return unicode.IsControl(r) || unicode.IsSpace(r)
	})
}
