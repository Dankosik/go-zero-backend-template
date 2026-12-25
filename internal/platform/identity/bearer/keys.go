package identity

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/coreos/go-oidc/v3/oidc"
	jose "github.com/go-jose/go-jose/v4"
)

// readyProbeJWT is a syntactically valid compact JWS with an invalid signature
// used solely to warm a freshly created oidc.RemoteKeySet during refresh.
const readyProbeJWT = "eyJhbGciOiJSUzI1NiIsImtpZCI6Il9fcmVhZHlfXyJ9.e30.AA"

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
		if !slices.Contains(allSafeAlgs, alg) || seen[alg] {
			return nil, fmt.Errorf("identity signing algorithm %q is not an allowed asymmetric algorithm: %w", raw, ErrConfig)
		}
		seen[alg] = true
		out = append(out, alg)
	}
	return out, nil
}

type jwksRoundTripper struct {
	base    http.RoundTripper
	allowed map[string]bool

	mu       sync.Mutex
	fetched  bool
	filtered []byte
	keyAlgs  map[string]string
}

func (rt *jwksRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	rt.mu.Lock()
	if rt.fetched {
		filtered := rt.filtered
		rt.mu.Unlock()
		if len(filtered) == 0 {
			return nil, ErrUnavailable
		}
		return jwksResponse(r, filtered), nil
	}
	rt.fetched = true
	rt.mu.Unlock()

	resp, err := rt.base.RoundTrip(r)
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
	filtered, keyAlgs, err := validateJWKS(body, rt.allowed)
	if err != nil {
		return nil, ErrUnavailable
	}
	rt.mu.Lock()
	rt.filtered = filtered
	rt.keyAlgs = keyAlgs
	rt.mu.Unlock()

	return jwksResponse(r, filtered), nil
}

func jwksResponse(r *http.Request, body []byte) *http.Response {
	return &http.Response{
		StatusCode:    http.StatusOK,
		Status:        "200 OK",
		Header:        http.Header{"Content-Type": {"application/json"}},
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       r,
	}
}

func (t *Trust) fetchKeySet(ctx context.Context) (*oidc.RemoteKeySet, map[string]string, error) {
	_, ep, err := t.ensureDiscovered(ctx)
	if err != nil {
		return nil, nil, ErrUnavailable
	}
	rt := &jwksRoundTripper{
		base:    readOnlyTransport{ctx: t.ctx, base: t.transport, maxBytes: t.cfg.MaxBytes},
		allowed: t.allowedAlgSet,
	}
	client := t.client
	client.Transport = rt
	keySet := oidc.NewRemoteKeySet(oidc.ClientContext(ctx, &client), ep.JWKSURL)
	if _, err := keySet.VerifySignature(ctx, readyProbeJWT); errors.Is(err, ErrUnavailable) {
		return nil, nil, ErrUnavailable
	}
	rt.mu.Lock()
	keyAlgs := rt.keyAlgs
	rt.mu.Unlock()
	if len(keyAlgs) == 0 {
		return nil, nil, ErrUnavailable
	}
	return keySet, keyAlgs, nil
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

func validateJWKS(body []byte, allowed map[string]bool) ([]byte, map[string]string, error) {
	if !jsontext.Value(body).IsValid() {
		return nil, nil, ErrUnavailable
	}
	var set rawJWKS
	if err := json.Unmarshal(body, &set); err != nil {
		return nil, nil, ErrUnavailable
	}
	keyAlgs := make(map[string]string, len(set.Keys))
	kept := make([]jsontext.Value, 0, len(set.Keys))
	for _, entry := range set.Keys {
		var meta rawJWKMeta
		if err := json.Unmarshal(entry, &meta); err != nil {
			return nil, nil, ErrUnavailable
		}
		if meta.D != "" || meta.K != "" || meta.X5U != "" {
			return nil, nil, ErrUnavailable
		}
		if (meta.USE != "" && meta.USE != "sig") ||
			(meta.KTY != "RSA" && meta.KTY != "EC" && meta.KTY != "OKP") ||
			(meta.ALG != "" && !allowed[meta.ALG]) {
			continue
		}
		if !validName(meta.KID) ||
			(meta.KeyOps != nil && !slices.Equal(meta.KeyOps, []string{"verify"})) {
			return nil, nil, ErrUnavailable
		}
		if _, dup := keyAlgs[meta.KID]; dup {
			return nil, nil, ErrUnavailable
		}
		var jwk jose.JSONWebKey
		if err := jwk.UnmarshalJSON(entry); err != nil || !jwk.Valid() || !jwk.IsPublic() || jwk.CertificatesURL != nil {
			return nil, nil, ErrUnavailable
		}
		if !validPublicKey(jwk.Key, meta.ALG) {
			return nil, nil, ErrUnavailable
		}
		keyAlgs[meta.KID] = meta.ALG
		kept = append(kept, entry)
	}
	if len(kept) == 0 {
		return nil, nil, ErrUnavailable
	}
	out, err := json.Marshal(rawJWKS{Keys: kept})
	if err != nil {
		return nil, nil, ErrUnavailable
	}
	return out, keyAlgs, nil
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
// non-empty kid, no embedded key headers) and verifies the signature against the warm oidc.RemoteKeySet.
// It implements oidc.KeySet.
func (t *Trust) VerifySignature(ctx context.Context, raw string) ([]byte, error) {
	if t == nil || t.ctx == nil || len(t.allowedAlgs) == 0 {
		return nil, ErrUnavailable
	}
	hdr, err := parseJWSHeader(raw, t.allowedAlgs)
	if err != nil {
		return nil, err
	}
	return t.verifySignedPayload(ctx, raw, hdr)
}

func (t *Trust) verifySignedPayload(ctx context.Context, raw string, hdr jose.Header) ([]byte, error) {
	snap := t.snapshot(ctx)
	if snap.keySet == nil {
		return nil, snap.refreshErr
	}
	keyAlg, ok := snap.keyAlgs[hdr.KeyID]
	if !ok {
		if snap.refreshErr != nil {
			return nil, snap.refreshErr
		}
		return nil, ErrInvalid
	}
	if keyAlg != "" && keyAlg != hdr.Algorithm {
		return nil, ErrInvalid
	}
	payload, err := snap.keySet.VerifySignature(ctx, raw)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return nil, ErrInvalid
	}
	return payload, nil
}

func parseJWSHeader(raw string, allowed []jose.SignatureAlgorithm) (jose.Header, error) {
	if !UniqueJWTFields(raw) {
		return jose.Header{}, ErrInvalid
	}
	jws, err := jose.ParseSignedCompact(raw, allowed)
	if err != nil || len(jws.Signatures) != 1 || len(jws.Signatures[0].Signature) == 0 {
		return jose.Header{}, ErrInvalid
	}
	hdr := jws.Signatures[0].Header
	if !validName(hdr.KeyID) || hdr.JSONWebKey != nil {
		return jose.Header{}, ErrInvalid
	}
	for _, forbidden := range []jose.HeaderKey{"jku", "x5u", "crit", "b64"} {
		if _, present := hdr.ExtraHeaders[forbidden]; present {
			return jose.Header{}, ErrInvalid
		}
	}
	return hdr, nil
}

// UniqueJWTFields reports whether raw is a three-segment compact JWS whose
// header and payload segments are valid base64url-encoded RFC 7493 JSON (unique object keys).
func UniqueJWTFields(raw string) bool {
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
