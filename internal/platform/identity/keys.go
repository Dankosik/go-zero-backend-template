package identity

import (
	"context"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/MicahParks/jwkset"
	"github.com/MicahParks/keyfunc/v3"
	"github.com/golang-jwt/jwt/v5"
)

func (t *Trust) fetch() (keyfunc.Keyfunc, error) {
	req, err := http.NewRequestWithContext(t.ctx, http.MethodGet, t.cfg.Issuer+"/protocol/openid-connect/certs", nil)
	if err != nil {
		return nil, err
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK || resp.ContentLength > t.cfg.MaxBytes {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
		return nil, ErrUnavailable
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, t.cfg.MaxBytes+1))
	if err != nil || int64(len(b)) > t.cfg.MaxBytes {
		return nil, ErrUnavailable
	}
	var set jwkset.JWKSMarshal
	if err := json.Unmarshal(b, &set); err != nil {
		return nil, err
	}
	return signingKeys(set)
}

func signingKeys(set jwkset.JWKSMarshal) (keyfunc.Keyfunc, error) {
	store := jwkset.NewMemoryStorage()
	seen := map[string]bool{}
	for _, entry := range set.Keys {
		if entry.KTY != "RSA" || (entry.ALG != "" && entry.ALG != "RS256") || (entry.USE != "" && entry.USE != "sig") {
			continue
		}
		if !validName(entry.KID) || seen[entry.KID] || entry.D != "" || entry.X5U != "" ||
			(entry.KEYOPS != nil && !slices.Equal(entry.KEYOPS, []jwkset.KEYOPS{"verify"})) {
			return nil, ErrUnavailable
		}
		jwk, err := jwkset.NewJWKFromMarshal(entry, jwkset.JWKMarshalOptions{}, jwkset.JWKValidateOptions{})
		if err != nil {
			return nil, err
		}
		pub, ok := jwk.Key().(*rsa.PublicKey)
		if !ok || pub.N.BitLen() < 2048 {
			return nil, ErrUnavailable
		}
		if err := store.KeyWrite(context.Background(), jwk); err != nil {
			return nil, err
		}
		seen[entry.KID] = true
	}
	if len(seen) == 0 {
		return nil, ErrUnavailable
	}
	return keyfunc.New(keyfunc.Options{Storage: store})
}

func (t *Trust) key(ctx context.Context, token *jwt.Token, typ string) (any, error) {
	kid, _ := token.Header["kid"].(string)
	if len(token.Header) != 3 || token.Header["alg"] != "RS256" || token.Header["typ"] != typ ||
		!validName(kid) || len(token.Signature) == 0 || !uniqueJWTFields(token.Raw) {
		return nil, ErrInvalid
	}
	keys, refreshErr := t.snapshot(ctx)
	if keys == nil {
		return nil, refreshErr
	}
	key, err := keys.KeyfuncCtx(ctx)(token)
	if err != nil {
		if refreshErr != nil {
			return nil, refreshErr
		}
		return nil, ErrInvalid
	}
	return key, nil
}

func uniqueJWTFields(raw string) bool {
	for range 2 {
		var part string
		part, raw, _ = strings.Cut(raw, ".")
		b, err := base64.RawURLEncoding.DecodeString(part)
		if err != nil || !jsontext.Value(b).IsValid() {
			return false
		}
	}
	return true
}
