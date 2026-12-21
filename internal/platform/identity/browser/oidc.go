package browser

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"strings"
	"unicode"

	"example.com/backend/internal/platform/identity"
)

type Identity struct {
	Issuer  string
	Subject string
	SID     string
}

func VerifyID(ctx context.Context, trust *identity.Trust, raw, clientID, nonce, accessToken string, refresh bool) (Identity, error) {
	c, err := verifyOIDC(ctx, trust, raw, "JWT", clientID)
	if err != nil {
		return Identity{}, err
	}
	sub, _ := c["sub"].(string)
	sid, _ := c["sid"].(string)
	if !validName(sub) || !validName(sid) {
		return Identity{}, identity.ErrInvalid
	}
	if _, present := c["nonce"]; !refresh || present {
		if nonce == "" || c["nonce"] != nonce {
			return Identity{}, identity.ErrInvalid
		}
	}
	if rawHash, present := c["at_hash"]; present {
		hash, ok := rawHash.(string)
		if !ok || hash == "" || accessToken == "" {
			return Identity{}, identity.ErrInvalid
		}
		sum := sha256.Sum256([]byte(accessToken))
		want := base64.RawURLEncoding.EncodeToString(sum[:len(sum)/2])
		if subtle.ConstantTimeCompare([]byte(hash), []byte(want)) != 1 {
			return Identity{}, identity.ErrInvalid
		}
	}
	return Identity{Issuer: trust.Issuer(), Subject: sub, SID: sid}, nil
}

func VerifyLogout(ctx context.Context, trust *identity.Trust, raw, clientID string) (Identity, error) {
	c, err := verifyOIDC(ctx, trust, raw, "logout+jwt", clientID)
	if err != nil {
		return Identity{}, err
	}
	if _, hasNonce := c["nonce"]; hasNonce {
		return Identity{}, identity.ErrInvalid
	}
	jti, _ := c["jti"].(string)
	sid, _ := c["sid"].(string)
	if !validName(jti) || !validName(sid) {
		return Identity{}, identity.ErrInvalid
	}
	sub, _ := c["sub"].(string)
	if _, present := c["sub"]; present && !validName(sub) {
		return Identity{}, identity.ErrInvalid
	}
	events, _ := c["events"].(map[string]any)
	if _, ok := events["http://schemas.openid.net/event/backchannel-logout"].(map[string]any); !ok {
		return Identity{}, identity.ErrInvalid
	}
	return Identity{Issuer: trust.Issuer(), Subject: sub, SID: sid}, nil
}

func verifyOIDC(ctx context.Context, trust *identity.Trust, raw, typ, clientID string) (map[string]any, error) {
	c, err := trust.Verify(ctx, raw, typ, clientID)
	if err != nil {
		if errors.Is(err, identity.ErrUnavailable) {
			return nil, err
		}
		return nil, identity.ErrInvalid
	}
	if azp, present := c["azp"]; present && azp != clientID {
		return nil, identity.ErrInvalid
	}
	return c, nil
}

func validName(s string) bool {
	return s != "" && strings.TrimSpace(s) == s && strings.IndexFunc(s, unicode.IsControl) == -1
}
