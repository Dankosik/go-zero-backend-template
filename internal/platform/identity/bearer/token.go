package identity

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strings"
)

// Access verifies a direct RFC 9068 Bearer access token (typ == "at+jwt") against p.
func (t *Trust) Access(ctx context.Context, raw string, p Profile) (Access, error) {
	if t == nil || t.ctx == nil || len(t.allowedAlgs) == 0 {
		return Access{}, ErrUnavailable
	}
	if p.Validate() != nil {
		return Access{}, ErrInvalid
	}
	return t.access(ctx, raw, p.ClientID, p.Audience, false)
}

// DelegatedAccess verifies an RFC 8693 / RFC 9068 delegated access token against p,
// requiring both a non-empty sid and azp == p.DelegatorClientID.
func (t *Trust) DelegatedAccess(ctx context.Context, raw string, p DelegatedProfile) (Access, error) {
	if t == nil || t.ctx == nil || len(t.allowedAlgs) == 0 {
		return Access{}, ErrUnavailable
	}
	if p.Validate() != nil {
		return Access{}, ErrInvalid
	}
	return t.access(ctx, raw, p.DelegatorClientID, p.Audience, true)
}

func (t *Trust) access(ctx context.Context, raw, clientID, audience string, delegated bool) (Access, error) {
	jws, err := parseJWS(raw, t.allowedAlgs)
	if err != nil {
		return Access{}, ErrInvalid
	}
	typ, _ := jws.header.ExtraHeaders["typ"].(string)
	if typ != "at+jwt" {
		return Access{}, ErrInvalid
	}
	payload, err := t.verifySignedPayload(ctx, jws)
	if err != nil {
		return Access{}, err
	}
	var claims map[string]jsontext.Value
	if err := json.Unmarshal(payload, &claims); err != nil {
		return Access{}, ErrInvalid
	}
	iss, ok := stringClaim(claims, "iss")
	if !ok || iss != t.cfg.Issuer || !exactAudience(claims, audience) {
		return Access{}, ErrInvalid
	}
	now := t.cfg.Now()
	skew := t.cfg.ClockSkew
	exp, status := evaluateClaimTimes(claims, now, skew)
	if status == claimTimesInvalid {
		return Access{}, ErrInvalid
	}
	sub, ok := stringClaim(claims, "sub")
	if !ok || !validName(sub) {
		return Access{}, ErrInvalid
	}
	jti, ok := stringClaim(claims, "jti")
	if !ok || !validName(jti) {
		return Access{}, ErrInvalid
	}
	cid, ok := stringClaim(claims, "client_id")
	if !ok || cid != clientID {
		return Access{}, ErrInvalid
	}
	var sid string
	if _, present := claims["sid"]; present || delegated {
		var ok bool
		sid, ok = stringClaim(claims, "sid")
		if !ok || !validName(sid) {
			return Access{}, ErrInvalid
		}
	}
	if _, present := claims["azp"]; present || delegated {
		azp, ok := stringClaim(claims, "azp")
		if !ok || azp != clientID {
			return Access{}, ErrInvalid
		}
	}
	scope, ok := parseScopes(claims)
	if !ok {
		return Access{}, ErrInvalid
	}
	if status == claimTimesExpired {
		return Access{}, ErrExpired
	}
	return Access{
		Issuer:    t.cfg.Issuer,
		Subject:   sub,
		ClientID:  clientID,
		SID:       sid,
		Scope:     scope,
		ExpiresAt: exp,
	}, nil
}

func parseScopes(claims map[string]jsontext.Value) (string, bool) {
	raw, present := claims["scope"]
	if !present {
		return "", true
	}
	if raw.Kind() != '"' {
		return "", false
	}
	var scope string
	if err := json.Unmarshal(raw, &scope); err != nil {
		return "", false
	}
	for s := range strings.SplitSeq(scope, " ") {
		if !ValidScope(s) {
			return "", false
		}
	}
	return scope, true
}
