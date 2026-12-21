package identity

import (
	"context"
	"crypto"
	"errors"
	"strings"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/golang-jwt/jwt/v5"
)

func (t *Trust) Access(ctx context.Context, raw string, p Profile) (Access, error) {
	if t == nil || t.ctx == nil {
		return Access{}, ErrUnavailable
	}
	if p.Validate() != nil {
		return Access{}, ErrInvalid
	}
	token, err := jwt.Parse(raw, func(token *jwt.Token) (any, error) {
		return t.key(ctx, token, "at+jwt")
	}, jwt.WithValidMethods([]string{"RS256"}), jwt.WithStrictDecoding(), jwt.WithIssuer(t.cfg.Issuer),
		jwt.WithAudience(p.Audience), jwt.WithTimeFunc(t.cfg.Now), jwt.WithIssuedAt(), jwt.WithExpirationRequired())
	if err != nil {
		switch {
		case errors.Is(err, ErrRefreshLimited):
			return Access{}, ErrRefreshLimited
		case errors.Is(err, ErrUnavailable):
			return Access{}, ErrUnavailable
		case errors.Is(err, jwt.ErrTokenExpired):
			return Access{}, ErrExpired
		default:
			return Access{}, ErrInvalid
		}
	}
	c := token.Claims.(jwt.MapClaims)
	aud, _ := c.GetAudience()
	exp, _ := c.GetExpirationTime()
	iat, _ := c.GetIssuedAt()
	sub, _ := c["sub"].(string)
	id, _ := c["jti"].(string)
	sid, _ := c["sid"].(string)
	_, hasSID := c["sid"]
	if len(aud) != 1 || !validName(sub) || !validName(id) || c["client_id"] != p.ClientID ||
		!clientMatches(c, p.ClientID) || iat == nil || iat.Unix() <= 0 || (hasSID && !validName(sid)) {
		return Access{}, ErrInvalid
	}
	scope, _ := c["scope"].(string)
	if _, present := c["scope"]; present {
		for s := range strings.SplitSeq(scope, " ") {
			if !ValidScope(s) {
				return Access{}, ErrInvalid
			}
		}
	}
	return Access{Issuer: t.cfg.Issuer, Subject: sub, ClientID: p.ClientID, SID: sid, Scope: scope, ExpiresAt: exp.Time}, nil
}

func clientMatches(c jwt.MapClaims, client string) bool {
	azp, present := c["azp"]
	return !present || azp == client
}

func (t *Trust) verifier(ctx context.Context, raw, clientID, typ string) (*oidc.IDTokenVerifier, error) {
	if t == nil || t.ctx == nil {
		return nil, ErrUnavailable
	}
	if !validName(clientID) {
		return nil, ErrInvalid
	}
	header, _, err := jwt.NewParser(jwt.WithStrictDecoding()).ParseUnverified(raw, jwt.MapClaims{})
	if err != nil {
		return nil, ErrInvalid
	}
	key, err := t.key(ctx, header, typ)
	if err != nil {
		return nil, err
	}
	set := &oidc.StaticKeySet{PublicKeys: []crypto.PublicKey{key}}
	return oidc.NewVerifier(t.cfg.Issuer, set, &oidc.Config{ClientID: clientID, SupportedSigningAlgs: []string{oidc.RS256}, Now: t.cfg.Now}), nil
}

func (t *Trust) validOIDC(c jwt.MapClaims, clientID string) bool {
	now := t.cfg.Now()
	aud, err := c.GetAudience()
	if err != nil || len(aud) != 1 || aud[0] != clientID || c["iss"] != t.cfg.Issuer || !clientMatches(c, clientID) {
		return false
	}
	iat, err := c.GetIssuedAt()
	if err != nil || iat == nil || iat.Unix() <= 0 || iat.After(now) {
		return false
	}
	exp, err := c.GetExpirationTime()
	if err != nil || exp == nil || !now.Before(exp.Time) {
		return false
	}
	nbf, err := c.GetNotBefore()
	return err == nil && (nbf == nil || !nbf.After(now))
}

func (t *Trust) ID(ctx context.Context, raw, clientID, nonce, accessToken string, refresh bool) (Identity, error) {
	v, err := t.verifier(ctx, raw, clientID, "JWT")
	if err != nil {
		return Identity{}, err
	}
	token, err := v.Verify(ctx, raw)
	var c jwt.MapClaims
	if err != nil || token.Claims(&c) != nil || !t.validOIDC(c, clientID) {
		return Identity{}, ErrInvalid
	}
	sid, _ := c["sid"].(string)
	if !validName(sid) || !validName(token.Subject) || c["sub"] != token.Subject {
		return Identity{}, ErrInvalid
	}
	if _, present := c["nonce"]; !refresh || present {
		if nonce == "" || c["nonce"] != nonce {
			return Identity{}, ErrInvalid
		}
	}
	if _, present := c["at_hash"]; present && (accessToken == "" || token.VerifyAccessToken(accessToken) != nil) {
		return Identity{}, ErrInvalid
	}
	return Identity{Issuer: token.Issuer, Subject: token.Subject, SID: sid}, nil
}

func (t *Trust) Logout(ctx context.Context, raw, clientID string) (Identity, error) {
	v, err := t.verifier(ctx, raw, clientID, "logout+jwt")
	if err != nil {
		return Identity{}, err
	}
	token, err := v.VerifyLogout(ctx, raw)
	var c jwt.MapClaims
	if err != nil || token.Claims(&c) != nil || !t.validOIDC(c, clientID) {
		return Identity{}, ErrInvalid
	}
	if !validName(token.TokenID) || c["jti"] != token.TokenID || !validName(token.SessionID) || c["sid"] != token.SessionID {
		return Identity{}, ErrInvalid
	}
	sub, _ := c["sub"].(string)
	if _, present := c["sub"]; sub != token.Subject || (present && !validName(sub)) {
		return Identity{}, ErrInvalid
	}
	events, _ := c["events"].(map[string]any)
	if _, ok := events["http://schemas.openid.net/event/backchannel-logout"].(map[string]any); !ok {
		return Identity{}, ErrInvalid
	}
	return Identity{Issuer: token.Issuer, Subject: token.Subject, SID: token.SessionID}, nil
}
