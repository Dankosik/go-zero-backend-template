package identity

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"math"
	"time"
)

func decodeBoundClaims(payload []byte, issuer, audience string) (map[string]jsontext.Value, bool) {
	var claims map[string]jsontext.Value
	if err := json.Unmarshal(payload, &claims); err != nil {
		return nil, false
	}
	iss, ok := stringClaim(claims, "iss")
	if !ok || iss != issuer || !exactAudience(claims, audience) {
		return nil, false
	}
	return claims, true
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

type claimTimesStatus uint8

const (
	claimTimesInvalid claimTimesStatus = iota
	claimTimesExpired
	claimTimesValid
)

func evaluateClaimTimes(claims map[string]jsontext.Value, now time.Time, skew time.Duration) (time.Time, claimTimesStatus) {
	exp, ok := timeClaim(claims, "exp")
	if !ok {
		return time.Time{}, claimTimesInvalid
	}
	iat, ok := timeClaim(claims, "iat")
	if !ok || iat.Unix() <= 0 || now.Add(skew).Before(iat) {
		return time.Time{}, claimTimesInvalid
	}
	if _, present := claims["nbf"]; present {
		nbf, ok := timeClaim(claims, "nbf")
		if !ok || now.Add(skew).Before(nbf) {
			return time.Time{}, claimTimesInvalid
		}
	}
	if !now.Before(exp.Add(skew)) {
		return exp, claimTimesExpired
	}
	return exp, claimTimesValid
}
