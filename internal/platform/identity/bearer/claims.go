package identity

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"math"
	"time"
)

type tokenClaims struct {
	Issuer          string         `json:"iss"`
	Audience        jsontext.Value `json:"aud"`
	Expires         jsontext.Value `json:"exp"`
	Issued          jsontext.Value `json:"iat"`
	NotBefore       jsontext.Value `json:"nbf"`
	Subject         jsontext.Value `json:"sub"`
	TokenID         jsontext.Value `json:"jti"`
	ClientID        jsontext.Value `json:"client_id"`
	SessionID       jsontext.Value `json:"sid"`
	AuthorizedParty jsontext.Value `json:"azp"`
	Scope           jsontext.Value `json:"scope"`
	Nonce           jsontext.Value `json:"nonce"`
	AccessHash      jsontext.Value `json:"at_hash"`
	Events          jsontext.Value `json:"events"`
}

func decodeBoundClaims(payload []byte, issuer, audience string) (*tokenClaims, bool) {
	var claims tokenClaims
	if err := json.Unmarshal(payload, &claims); err != nil || claims.Issuer != issuer || !exactAudience(claims.Audience, audience) {
		return nil, false
	}
	return &claims, true
}

func stringClaim(raw jsontext.Value) (string, bool) {
	if raw.Kind() != '"' {
		return "", false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}

func exactAudience(raw jsontext.Value, want string) bool {
	switch raw.Kind() {
	case '"':
		s, ok := stringClaim(raw)
		return ok && s == want
	case '[':
		var list []string
		return json.Unmarshal(raw, &list) == nil && len(list) == 1 && list[0] == want
	default:
		return false
	}
}

func timeClaim(raw jsontext.Value) (time.Time, bool) {
	if raw.Kind() != '0' {
		return time.Time{}, false
	}
	var n float64
	if err := json.Unmarshal(raw, &n); err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
		return time.Time{}, false
	}
	sec, frac := math.Modf(n)
	return time.Unix(int64(sec), int64(math.Round(frac*1e9))), true
}

type claimTimesStatus uint8

const (
	claimTimesInvalid claimTimesStatus = iota
	claimTimesExpired
	claimTimesValid
)

func evaluateClaimTimes(claims *tokenClaims, now time.Time, skew time.Duration) (time.Time, claimTimesStatus) {
	exp, ok := timeClaim(claims.Expires)
	if !ok {
		return time.Time{}, claimTimesInvalid
	}
	iat, ok := timeClaim(claims.Issued)
	if !ok || iat.Unix() <= 0 || now.Add(skew).Before(iat) {
		return time.Time{}, claimTimesInvalid
	}
	if claims.NotBefore != nil {
		nbf, ok := timeClaim(claims.NotBefore)
		if !ok || now.Add(skew).Before(nbf) {
			return time.Time{}, claimTimesInvalid
		}
	}
	if !now.Before(exp.Add(skew)) {
		return exp, claimTimesExpired
	}
	return exp, claimTimesValid
}
