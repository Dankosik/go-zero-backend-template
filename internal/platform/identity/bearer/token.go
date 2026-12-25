package identity

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"math"
	"strings"
	"time"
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
	hdr, err := parseJWSHeader(raw, t.allowedAlgs)
	if err != nil {
		return Access{}, ErrInvalid
	}
	typ, _ := hdr.ExtraHeaders["typ"].(string)
	if typ != "at+jwt" {
		return Access{}, ErrInvalid
	}
	payload, err := t.verifySignedPayload(ctx, raw, hdr)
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
	exp, ok := timeClaim(claims, "exp")
	if !ok {
		return Access{}, ErrInvalid
	}
	iat, ok := timeClaim(claims, "iat")
	if !ok || iat.Unix() <= 0 || now.Add(skew).Before(iat) {
		return Access{}, ErrInvalid
	}
	if _, hasNBF := claims["nbf"]; hasNBF {
		nbf, ok := timeClaim(claims, "nbf")
		if !ok || now.Add(skew).Before(nbf) {
			return Access{}, ErrInvalid
		}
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
	sid, hasSID := optionalStringClaim(claims, "sid")
	if hasSID && !validName(sid) {
		return Access{}, ErrInvalid
	}
	azp, hasAZP := optionalStringClaim(claims, "azp")
	if delegated {
		if !hasSID || !hasAZP || azp != clientID {
			return Access{}, ErrInvalid
		}
	} else if _, rawHasAZP := claims["azp"]; rawHasAZP && (!hasAZP || azp != clientID) {
		return Access{}, ErrInvalid
	} else if _, rawHasSID := claims["sid"]; rawHasSID && !hasSID {
		return Access{}, ErrInvalid
	}
	scope, ok := parseScopes(claims)
	if !ok {
		return Access{}, ErrInvalid
	}
	if !now.Before(exp.Add(skew)) {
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

func stringClaim(claims map[string]jsontext.Value, key string) (string, bool) {
	raw, present := claims[key]
	if !present || raw.Kind() != '"' {
		return "", false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}

func optionalStringClaim(claims map[string]jsontext.Value, key string) (string, bool) {
	raw, present := claims[key]
	if !present {
		return "", false
	}
	if raw.Kind() != '"' {
		return "", false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}

func exactAudience(claims map[string]jsontext.Value, want string) bool {
	raw, present := claims["aud"]
	if !present {
		return false
	}
	switch raw.Kind() {
	case '"':
		var s string
		return json.Unmarshal(raw, &s) == nil && s == want
	case '[':
		var list []string
		return json.Unmarshal(raw, &list) == nil && len(list) == 1 && list[0] == want
	default:
		return false
	}
}

func timeClaim(claims map[string]jsontext.Value, key string) (time.Time, bool) {
	raw, present := claims[key]
	if !present || raw.Kind() != '0' {
		return time.Time{}, false
	}
	var n float64
	if err := json.Unmarshal(raw, &n); err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
		return time.Time{}, false
	}
	sec, frac := math.Modf(n)
	return time.Unix(int64(sec), int64(math.Round(frac*1e9))), true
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
