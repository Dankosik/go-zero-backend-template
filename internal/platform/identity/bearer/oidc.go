package identity

import (
	"context"
	"crypto/subtle"
	"encoding/json/jsontext"
	"encoding/json/v2"

	"github.com/coreos/go-oidc/v3/oidc"
	jose "github.com/go-jose/go-jose/v4"
)

const backchannelLogoutEvent = "http://schemas.openid.net/event/backchannel-logout"

type Principal struct {
	Issuer  string
	Subject string
	SID     string
}

type IDBinding struct {
	ClientID    string
	Nonce       string
	AccessToken string
}

type verifiedPayloadKeySet []byte

func (p verifiedPayloadKeySet) VerifySignature(context.Context, string) ([]byte, error) {
	return p, nil
}

func (t *Trust) VerifyLoginID(ctx context.Context, raw string, want IDBinding) (Principal, error) {
	if t == nil || t.ctx == nil || len(t.allowedAlgs) == 0 {
		return Principal{}, ErrUnavailable
	}
	if !ValidStrictName(want.ClientID) || want.Nonce == "" {
		return Principal{}, ErrInvalid
	}
	jws, err := parseJWS(raw, t.allowedAlgs)
	if err != nil {
		return Principal{}, ErrInvalid
	}
	if rawTyp, present := jws.header.ExtraHeaders[jose.HeaderType]; present {
		typ, ok := rawTyp.(string)
		if !ok || (typ != "" && typ != "JWT") {
			return Principal{}, ErrInvalid
		}
	}
	payload, err := t.verifySignedPayload(ctx, jws)
	if err != nil {
		return Principal{}, err
	}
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
	sub, okSub := stringClaim(claims.Subject)
	sid, okSID := stringClaim(claims.SessionID)
	nonce, okNonce := stringClaim(claims.Nonce)
	if !okSub || !okSID || !okNonce || !ValidStrictName(sub) || !ValidStrictName(sid) ||
		subtle.ConstantTimeCompare([]byte(nonce), []byte(want.Nonce)) != 1 {
		return Principal{}, ErrInvalid
	}
	if claims.AccessHash != nil {
		if atHash, ok := stringClaim(claims.AccessHash); !ok || atHash == "" || want.AccessToken == "" || tok.VerifyAccessToken(want.AccessToken) != nil {
			return Principal{}, ErrInvalid
		}
	}
	return Principal{Issuer: t.cfg.Issuer, Subject: sub, SID: sid}, nil
}

func (t *Trust) VerifyLogout(ctx context.Context, raw, clientID string) (Principal, error) {
	if t == nil || t.ctx == nil || len(t.allowedAlgs) == 0 {
		return Principal{}, ErrUnavailable
	}
	if !ValidStrictName(clientID) {
		return Principal{}, ErrInvalid
	}
	jws, err := parseJWS(raw, t.allowedAlgs)
	if err != nil {
		return Principal{}, ErrInvalid
	}
	typ, _ := jws.header.ExtraHeaders[jose.HeaderType].(string)
	if typ != "logout+jwt" {
		return Principal{}, ErrInvalid
	}
	payload, err := t.verifySignedPayload(ctx, jws)
	if err != nil {
		return Principal{}, err
	}
	claims, ok := t.parseOIDCClaims(payload, clientID)
	if !ok {
		return Principal{}, ErrInvalid
	}
	if claims.Nonce != nil {
		return Principal{}, ErrInvalid
	}
	jti, okJTI := stringClaim(claims.TokenID)
	sid, okSID := stringClaim(claims.SessionID)
	if !okJTI || !okSID || !ValidStrictName(jti) || !ValidStrictName(sid) {
		return Principal{}, ErrInvalid
	}
	var sub string
	if claims.Subject != nil {
		if sub, ok = stringClaim(claims.Subject); !ok || !ValidStrictName(sub) {
			return Principal{}, ErrInvalid
		}
	}
	if claims.Events.Kind() != '{' {
		return Principal{}, ErrInvalid
	}
	var events map[string]jsontext.Value
	if err := json.Unmarshal(claims.Events, &events); err != nil {
		return Principal{}, ErrInvalid
	}
	if ev, ok := events[backchannelLogoutEvent]; !ok || ev.Kind() != '{' {
		return Principal{}, ErrInvalid
	}
	return Principal{Issuer: t.cfg.Issuer, Subject: sub, SID: sid}, nil
}

func (t *Trust) parseOIDCClaims(payload []byte, clientID string) (*tokenClaims, bool) {
	claims, ok := decodeBoundClaims(payload, t.cfg.Issuer, clientID)
	if !ok {
		return nil, false
	}
	if claims.AuthorizedParty != nil {
		if azp, ok := stringClaim(claims.AuthorizedParty); !ok || azp != clientID {
			return nil, false
		}
	}
	now, skew := t.cfg.Now(), t.cfg.ClockSkew
	if _, status := evaluateClaimTimes(claims, now, skew); status != claimTimesValid {
		return nil, false
	}
	return claims, true
}
