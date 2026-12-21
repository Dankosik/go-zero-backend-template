package identity

import (
	"context"
	"errors"
	"strings"

	"github.com/golang-jwt/jwt/v5"
)

func (t *Trust) Verify(ctx context.Context, raw, typ, audience string) (map[string]any, error) {
	c, expired, err := t.parse(ctx, raw, typ, audience)
	if err != nil {
		return nil, err
	}
	if expired {
		return nil, ErrExpired
	}
	return map[string]any(c), nil
}

func (t *Trust) Access(ctx context.Context, raw string, p Profile) (Access, error) {
	if t == nil || t.ctx == nil {
		return Access{}, ErrUnavailable
	}
	if p.Validate() != nil {
		return Access{}, ErrInvalid
	}
	c, expired, err := t.parse(ctx, raw, "at+jwt", p.Audience)
	if err != nil {
		return Access{}, err
	}
	exp, _ := c.GetExpirationTime()
	sub, _ := c["sub"].(string)
	id, _ := c["jti"].(string)
	sid, _ := c["sid"].(string)
	_, hasSID := c["sid"]
	if !validName(sub) || !validName(id) || c["client_id"] != p.ClientID ||
		!clientMatches(c, p.ClientID) || (hasSID && !validName(sid)) {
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
	if expired {
		return Access{}, ErrExpired
	}
	return Access{Issuer: t.cfg.Issuer, Subject: sub, ClientID: p.ClientID, SID: sid, Scope: scope, ExpiresAt: exp.Time}, nil
}

func (t *Trust) parse(ctx context.Context, raw, typ, audience string) (jwt.MapClaims, bool, error) {
	if t == nil || t.ctx == nil {
		return nil, false, ErrUnavailable
	}
	if !validName(typ) || !validName(audience) {
		return nil, false, ErrInvalid
	}
	token, err := jwt.Parse(raw, func(token *jwt.Token) (any, error) {
		return t.key(ctx, token, typ)
	}, jwt.WithValidMethods([]string{"RS256"}), jwt.WithStrictDecoding(), jwt.WithIssuer(t.cfg.Issuer),
		jwt.WithAudience(audience), jwt.WithTimeFunc(t.cfg.Now), jwt.WithIssuedAt(), jwt.WithExpirationRequired())
	expired := false
	if err != nil {
		switch {
		case errors.Is(err, ErrRefreshLimited):
			return nil, false, ErrRefreshLimited
		case errors.Is(err, ErrUnavailable):
			return nil, false, ErrUnavailable
		case isExpiredOnly(err):
			expired = true
		default:
			return nil, false, ErrInvalid
		}
	}
	if token == nil {
		return nil, false, ErrInvalid
	}
	c, ok := token.Claims.(jwt.MapClaims)
	if !ok {
		return nil, false, ErrInvalid
	}
	aud, _ := c.GetAudience()
	exp, _ := c.GetExpirationTime()
	iat, _ := c.GetIssuedAt()
	if len(aud) != 1 || aud[0] != audience || c["iss"] != t.cfg.Issuer || iat == nil || iat.Unix() <= 0 || exp == nil {
		return nil, false, ErrInvalid
	}
	return c, expired, nil
}

func isExpiredOnly(err error) bool {
	if !errors.Is(err, jwt.ErrTokenExpired) {
		return false
	}
	for _, other := range []error{
		jwt.ErrTokenMalformed,
		jwt.ErrTokenUnverifiable,
		jwt.ErrTokenSignatureInvalid,
		jwt.ErrTokenRequiredClaimMissing,
		jwt.ErrTokenInvalidAudience,
		jwt.ErrTokenUsedBeforeIssued,
		jwt.ErrTokenInvalidIssuer,
		jwt.ErrTokenInvalidSubject,
		jwt.ErrTokenNotValidYet,
		jwt.ErrTokenInvalidId,
		jwt.ErrInvalidType,
	} {
		if errors.Is(err, other) {
			return false
		}
	}
	return true
}

func clientMatches(c jwt.MapClaims, client string) bool {
	azp, present := c["azp"]
	return !present || azp == client
}
