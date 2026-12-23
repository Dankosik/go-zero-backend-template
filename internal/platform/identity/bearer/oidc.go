package identity

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"

	"github.com/golang-jwt/jwt/v5"
)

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

func (t *Trust) VerifyLoginID(ctx context.Context, raw string, want IDBinding) (Principal, error) {
	return t.verifyID(ctx, raw, want, false)
}

func (t *Trust) VerifyRefreshID(ctx context.Context, raw string, want IDBinding) (Principal, error) {
	return t.verifyID(ctx, raw, want, true)
}

func (t *Trust) verifyID(ctx context.Context, raw string, want IDBinding, refresh bool) (Principal, error) {
	c, err := t.verifyOIDC(ctx, raw, "JWT", want.ClientID)
	if err != nil {
		return Principal{}, err
	}
	sub, _ := c["sub"].(string)
	sid, _ := c["sid"].(string)
	if !validName(sub) || !validName(sid) {
		return Principal{}, ErrInvalid
	}
	if _, present := c["nonce"]; !refresh || present {
		if want.Nonce == "" || c["nonce"] != want.Nonce {
			return Principal{}, ErrInvalid
		}
	}
	if rawHash, present := c["at_hash"]; present {
		hash, ok := rawHash.(string)
		if !ok || hash == "" || want.AccessToken == "" {
			return Principal{}, ErrInvalid
		}
		sum := sha256.Sum256([]byte(want.AccessToken))
		var wantHash [22]byte
		base64.RawURLEncoding.Encode(wantHash[:], sum[:len(sum)/2])
		if subtle.ConstantTimeCompare([]byte(hash), wantHash[:]) != 1 {
			return Principal{}, ErrInvalid
		}
	}
	return Principal{Issuer: t.cfg.Issuer, Subject: sub, SID: sid}, nil
}

func (t *Trust) VerifyLogout(ctx context.Context, raw, clientID string) (Principal, error) {
	c, err := t.verifyOIDC(ctx, raw, "logout+jwt", clientID)
	if err != nil {
		return Principal{}, err
	}
	if _, hasNonce := c["nonce"]; hasNonce {
		return Principal{}, ErrInvalid
	}
	jti, _ := c["jti"].(string)
	sid, _ := c["sid"].(string)
	if !validName(jti) || !validName(sid) {
		return Principal{}, ErrInvalid
	}
	sub, _ := c["sub"].(string)
	if _, present := c["sub"]; present && !validName(sub) {
		return Principal{}, ErrInvalid
	}
	events, _ := c["events"].(map[string]any)
	if _, ok := events["http://schemas.openid.net/event/backchannel-logout"].(map[string]any); !ok {
		return Principal{}, ErrInvalid
	}
	return Principal{Issuer: t.cfg.Issuer, Subject: sub, SID: sid}, nil
}

func (t *Trust) verifyOIDC(ctx context.Context, raw, typ, clientID string) (jwt.MapClaims, error) {
	tok, err := t.parse(ctx, raw, typ, clientID)
	if err != nil {
		if errors.Is(err, ErrUnavailable) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return nil, ErrInvalid
	}
	if tok.expired || !azpMatches(tok.claims, clientID) {
		return nil, ErrInvalid
	}
	return tok.claims, nil
}
