package identity

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func (t *Trust) Access(ctx context.Context, raw string, p Profile) (Access, error) {
	if t == nil || t.ctx == nil || t.parser == nil {
		return Access{}, ErrUnavailable
	}
	if p.Validate() != nil {
		return Access{}, ErrInvalid
	}
	c, exp, expired, err := t.parse(ctx, raw, "at+jwt", p.Audience)
	if err != nil {
		return Access{}, err
	}
	sub, _ := c["sub"].(string)
	id, _ := c["jti"].(string)
	sid, _ := c["sid"].(string)
	_, hasSID := c["sid"]
	if !validName(sub) || !validName(id) || c["client_id"] != p.ClientID ||
		!azpMatches(c, p.ClientID) || (hasSID && !validName(sid)) {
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
	return Access{Issuer: t.cfg.Issuer, Subject: sub, ClientID: p.ClientID, SID: sid, Scope: scope, ExpiresAt: exp}, nil
}

func (t *Trust) DelegatedAccess(ctx context.Context, raw string, p DelegatedProfile) (Access, error) {
	if t == nil || t.ctx == nil || t.parser == nil {
		return Access{}, ErrUnavailable
	}
	if p.Validate() != nil {
		return Access{}, ErrInvalid
	}
	c, exp, expired, err := t.parse(ctx, raw, "at+jwt", p.Audience)
	if err != nil {
		return Access{}, err
	}
	sub, _ := c["sub"].(string)
	id, _ := c["jti"].(string)
	sid, _ := c["sid"].(string)
	azp, _ := c["azp"].(string)
	if !validName(sub) || !validName(id) || !validName(sid) ||
		c["client_id"] != p.DelegatorClientID || azp != p.DelegatorClientID {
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
	return Access{Issuer: t.cfg.Issuer, Subject: sub, ClientID: p.DelegatorClientID, SID: sid, Scope: scope, ExpiresAt: exp}, nil
}

func (t *Trust) parse(ctx context.Context, raw, typ, audience string) (jwt.MapClaims, time.Time, bool, error) {
	if t == nil || t.ctx == nil || t.parser == nil {
		return nil, time.Time{}, false, ErrUnavailable
	}
	if !validName(typ) || !validName(audience) {
		return nil, time.Time{}, false, ErrInvalid
	}
	c := jwt.MapClaims{}
	if _, err := t.parser.ParseWithClaims(raw, c, func(token *jwt.Token) (any, error) {
		return t.key(ctx, token, typ)
	}); err != nil {
		switch {
		case errors.Is(err, context.Canceled):
			return nil, time.Time{}, false, context.Canceled
		case errors.Is(err, context.DeadlineExceeded):
			return nil, time.Time{}, false, context.DeadlineExceeded
		case errors.Is(err, ErrRefreshLimited):
			return nil, time.Time{}, false, ErrRefreshLimited
		case errors.Is(err, ErrUnavailable):
			return nil, time.Time{}, false, ErrUnavailable
		default:
			return nil, time.Time{}, false, ErrInvalid
		}
	}
	now := t.cfg.Now()
	aud, audErr := c.GetAudience()
	exp, expErr := c.GetExpirationTime()
	iat, iatErr := c.GetIssuedAt()
	nbf, nbfErr := c.GetNotBefore()
	if audErr != nil || len(aud) != 1 || aud[0] != audience || c["iss"] != t.cfg.Issuer ||
		expErr != nil || exp == nil ||
		iatErr != nil || iat == nil || iat.Unix() <= 0 || now.Before(iat.Time) ||
		nbfErr != nil || (nbf != nil && now.Before(nbf.Time)) {
		return nil, time.Time{}, false, ErrInvalid
	}
	return c, exp.Time, !now.Before(exp.Time), nil
}

func azpMatches(c jwt.MapClaims, client string) bool {
	azp, present := c["azp"]
	return !present || azp == client
}
