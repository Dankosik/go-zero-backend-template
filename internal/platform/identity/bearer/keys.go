package identity

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"

	jose "github.com/go-jose/go-jose/v4"
)

var allSafeAlgs = []jose.SignatureAlgorithm{
	jose.RS256, jose.RS384, jose.RS512,
	jose.PS256, jose.PS384, jose.PS512,
	jose.ES256, jose.ES384, jose.ES512,
	jose.EdDSA,
}

func parseAllowedAlgs(in []string) ([]jose.SignatureAlgorithm, error) {
	if len(in) == 0 {
		return slices.Clone(allSafeAlgs), nil
	}
	out := make([]jose.SignatureAlgorithm, 0, len(in))
	seen := make(map[jose.SignatureAlgorithm]bool, len(in))
	for _, raw := range in {
		alg := jose.SignatureAlgorithm(raw)
		if !slices.Contains(allSafeAlgs, alg) {
			return nil, fmt.Errorf("identity signing algorithm is not an allowed asymmetric algorithm: %w", ErrConfig)
		}
		if seen[alg] {
			return nil, fmt.Errorf("duplicate identity signing algorithm %q: %w", alg, ErrConfig)
		}
		seen[alg] = true
		out = append(out, alg)
	}
	return out, nil
}

func (t *Trust) fetchKeys(ctx context.Context) (map[string]jose.JSONWebKey, error) {
	ep, err := t.Endpoints(ctx)
	if err != nil {
		return nil, ErrUnavailable
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ep.JWKSURL, http.NoBody)
	if err != nil {
		return nil, ErrUnavailable
	}
	resp, err := t.boundedClient().Do(req)
	if err != nil {
		return nil, ErrUnavailable
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
		return nil, ErrUnavailable
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, ErrUnavailable
	}
	return validateJWKS(body, t.allowedAlgSet)
}

type rawJWKS struct {
	Keys []jsontext.Value `json:"keys"`
}

type rawJWKMeta struct {
	KTY    string   `json:"kty"`
	KID    string   `json:"kid"`
	USE    string   `json:"use"`
	ALG    string   `json:"alg"`
	KeyOps []string `json:"key_ops"`
	D      string   `json:"d"`
	K      string   `json:"k"`
	X5U    string   `json:"x5u"`
}

func validateJWKS(body []byte, allowed map[string]bool) (map[string]jose.JSONWebKey, error) {
	if !jsontext.Value(body).IsValid() {
		return nil, ErrUnavailable
	}
	var set rawJWKS
	if err := json.Unmarshal(body, &set); err != nil {
		return nil, ErrUnavailable
	}
	keys := make(map[string]jose.JSONWebKey, len(set.Keys))
	for _, entry := range set.Keys {
		var meta rawJWKMeta
		if err := json.Unmarshal(entry, &meta); err != nil {
			return nil, ErrUnavailable
		}
		if meta.D != "" || meta.K != "" || meta.X5U != "" {
			return nil, ErrUnavailable
		}
		if (meta.USE != "" && meta.USE != "sig") ||
			(meta.KTY != "RSA" && meta.KTY != "EC" && meta.KTY != "OKP") ||
			(meta.ALG != "" && !allowed[meta.ALG]) {
			continue
		}
		if !validName(meta.KID) ||
			(meta.KeyOps != nil && !slices.Equal(meta.KeyOps, []string{"verify"})) {
			return nil, ErrUnavailable
		}
		if _, dup := keys[meta.KID]; dup {
			return nil, ErrUnavailable
		}
		var jwk jose.JSONWebKey
		if err := jwk.UnmarshalJSON(entry); err != nil || !jwk.Valid() || !jwk.IsPublic() || jwk.CertificatesURL != nil {
			return nil, ErrUnavailable
		}
		if !validPublicKey(jwk.Key, meta.ALG) {
			return nil, ErrUnavailable
		}
		keys[meta.KID] = jwk
	}
	if len(keys) == 0 {
		return nil, ErrUnavailable
	}
	return keys, nil
}

func validPublicKey(key any, alg string) bool {
	switch pub := key.(type) {
	case *rsa.PublicKey:
		if pub == nil || pub.N == nil || pub.N.BitLen() < 2048 {
			return false
		}
		return alg == "" || strings.HasPrefix(alg, "RS") || strings.HasPrefix(alg, "PS")
	case *ecdsa.PublicKey:
		if pub == nil {
			return false
		}
		switch pub.Curve {
		case elliptic.P256():
			return alg == "" || alg == string(jose.ES256)
		case elliptic.P384():
			return alg == "" || alg == string(jose.ES384)
		case elliptic.P521():
			return alg == "" || alg == string(jose.ES512)
		default:
			return false
		}
	case ed25519.PublicKey:
		return len(pub) == ed25519.PublicKeySize && (alg == "" || alg == string(jose.EdDSA))
	default:
		return false
	}
}

// VerifySignature validates JWS header invariants (unique JSON fields, allowed asymmetric alg,
// non-empty kid, no embedded key headers) and verifies the signature against the warm JWKS cache.
// It implements oidc.KeySet.
func (t *Trust) VerifySignature(ctx context.Context, raw string) ([]byte, error) {
	if t == nil || t.ctx == nil || len(t.allowedAlgs) == 0 {
		return nil, ErrUnavailable
	}
	jws, err := parseJWS(raw, t.allowedAlgs)
	if err != nil {
		return nil, err
	}
	return t.verifySignedPayload(ctx, jws)
}

func (t *Trust) verifySignedPayload(ctx context.Context, jws parsedJWS) ([]byte, error) {
	snap := t.snapshot(ctx)
	if len(snap.keys) == 0 {
		return nil, snap.refreshErr
	}
	key, ok := snap.keys[jws.header.KeyID]
	if !ok {
		if snap.refreshErr != nil {
			return nil, snap.refreshErr
		}
		return nil, ErrInvalid
	}
	if key.Algorithm != "" && key.Algorithm != jws.header.Algorithm {
		return nil, ErrInvalid
	}
	payload, err := jws.signature.Verify(&key)
	if err != nil {
		return nil, ErrInvalid
	}
	return payload, nil
}

type parsedJWS struct {
	signature *jose.JSONWebSignature
	header    jose.Header
}

func parseJWS(raw string, allowed []jose.SignatureAlgorithm) (parsedJWS, error) {
	if !uniqueJWTFields(raw) {
		return parsedJWS{}, ErrInvalid
	}
	jws, err := jose.ParseSignedCompact(raw, allowed)
	if err != nil || len(jws.Signatures) != 1 || len(jws.Signatures[0].Signature) == 0 {
		return parsedJWS{}, ErrInvalid
	}
	hdr := jws.Signatures[0].Header
	if !validName(hdr.KeyID) || hdr.JSONWebKey != nil {
		return parsedJWS{}, ErrInvalid
	}
	for _, forbidden := range []jose.HeaderKey{"jku", "x5u", "crit", "b64"} {
		if _, present := hdr.ExtraHeaders[forbidden]; present {
			return parsedJWS{}, ErrInvalid
		}
	}
	return parsedJWS{signature: jws, header: hdr}, nil
}

func uniqueJWTFields(raw string) bool {
	head, rest, ok := strings.Cut(raw, ".")
	if !ok {
		return false
	}
	payload, sig, ok := strings.Cut(rest, ".")
	if !ok || sig == "" || strings.Contains(sig, ".") {
		return false
	}
	for _, part := range [2]string{head, payload} {
		b, err := base64.RawURLEncoding.DecodeString(part)
		if err != nil || !jsontext.Value(b).IsValid() {
			return false
		}
	}
	return true
}
