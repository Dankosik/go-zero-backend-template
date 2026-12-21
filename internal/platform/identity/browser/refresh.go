package browser

import (
	"context"
	"errors"
	"net/http/httptrace"
	"strings"
	"sync/atomic"

	"golang.org/x/oauth2"

	"example.com/backend/internal/platform/identity"
)

var errNotSent = errors.New("refresh not sent")

func (s *Server) refresh(ctx context.Context, cookie string, row session, pair tokens, current identity.Access) (identity.Access, error) {
	request, cancel := context.WithTimeout(ctx, s.cfg.RefreshTimeout)
	defer cancel()
	tag, err := s.pool.Exec(request, `UPDATE identity_sessions SET refreshing_until=clock_timestamp()+2*$3::interval
		WHERE cookie_hash=$1 AND version=$2 AND refreshing_until IS NULL AND `+activeSession,
		row.Hash, row.Version, s.cfg.RefreshTimeout)
	if err != nil || tag.RowsAffected() == 0 {
		return identity.Access{}, identity.ErrUnavailable
	}

	next, access, err := s.exchangeRefresh(request, row, pair)
	finish, stop := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.RefreshTimeout)
	defer stop()
	switch {
	case errors.Is(err, errNotSent):
		record(ctx, "refresh", "not_sent")
		tag, err := s.pool.Exec(finish, `UPDATE identity_sessions SET refreshing_until=NULL
			WHERE cookie_hash=$1 AND version=$2 AND refreshing_until IS NOT NULL AND `+activeSession, row.Hash, row.Version)
		if err != nil || tag.RowsAffected() == 0 || !current.ExpiresAt.After(s.cfg.Now()) {
			return identity.Access{}, identity.ErrUnavailable
		}
		return s.verifyAccess(finish, row, pair.Access)
	case errors.Is(err, identity.ErrUnavailable) && current.ExpiresAt.After(s.cfg.Now()):
		record(ctx, "refresh", "unavailable")
		next = pair
		next.Refresh = ""
	case err != nil:
		return s.resolve(finish, cookie, row, err)
	}

	replacement := row
	replacement.KeyID = s.cfg.ActiveKey
	replacement.Version++
	sealed, err := s.seal(replacement, next)
	if err != nil {
		return s.resolve(finish, cookie, row, err)
	}
	tag, err = s.pool.Exec(finish, `UPDATE identity_sessions
		SET key_id=$3, sealed=$4, version=version+1, refreshing_until=NULL
		WHERE cookie_hash=$1 AND version=$2 AND refreshing_until IS NOT NULL AND `+activeSession,
		row.Hash, row.Version, replacement.KeyID, sealed)
	if err != nil {
		return s.resolve(finish, cookie, row, identity.ErrUnavailable)
	}
	if tag.RowsAffected() == 0 {
		return identity.Access{}, identity.ErrInvalid
	}
	if next.Refresh == "" {
		return s.verifyAccess(finish, replacement, next.Access)
	}
	if !access.ExpiresAt.After(s.cfg.Now()) {
		return identity.Access{}, identity.ErrInvalid
	}
	return access, nil
}

func (s *Server) resolve(ctx context.Context, cookie string, row session, failure error) (identity.Access, error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM identity_sessions
		WHERE cookie_hash=$1 AND version=$2 AND refreshing_until IS NOT NULL`, row.Hash, row.Version)
	if err != nil {
		return identity.Access{}, identity.ErrUnavailable
	}
	if tag.RowsAffected() == 1 {
		return identity.Access{}, failure
	}
	confirmed, pair, pending, err := s.read(ctx, cookie)
	if err != nil {
		return identity.Access{}, err
	}
	if pending || confirmed.Version <= row.Version {
		return identity.Access{}, identity.ErrUnavailable
	}
	return s.verifyAccess(ctx, confirmed, pair.Access)
}

func (s *Server) exchangeRefresh(ctx context.Context, row session, pair tokens) (tokens, identity.Access, error) {
	var connected atomic.Bool
	ctx = httptrace.WithClientTrace(s.oauthContext(ctx), &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { connected.Store(true) },
	})
	token, err := s.oauth.TokenSource(ctx, &oauth2.Token{RefreshToken: pair.Refresh}).Token()
	if err != nil {
		var response *oauth2.RetrieveError
		switch {
		case errors.As(err, &response):
			if response.ErrorCode == "invalid_grant" {
				record(ctx, "refresh", "invalid_grant")
				return tokens{}, identity.Access{}, identity.ErrInvalid
			}
			return tokens{}, identity.Access{}, identity.ErrUnavailable
		case !connected.Load():
			return tokens{}, identity.Access{}, errNotSent
		default:
			record(ctx, "refresh", "ambiguous")
			return tokens{}, identity.Access{}, identity.ErrInvalid
		}
	}
	if !strings.EqualFold(token.TokenType, "Bearer") || token.RefreshToken == "" || token.RefreshToken == pair.Refresh {
		return tokens{}, identity.Access{}, identity.ErrInvalid
	}
	access, err := s.verifyAccess(ctx, row, token.AccessToken)
	if err != nil {
		return tokens{}, identity.Access{}, err
	}
	previous := identity.Access{Scope: pair.Scope}
	for scope := range strings.SplitSeq(access.Scope, " ") {
		if !previous.HasScope(scope) {
			return tokens{}, identity.Access{}, identity.ErrInvalid
		}
	}
	if extra := token.Extra("id_token"); extra != nil {
		raw, _ := extra.(string)
		id, err := s.trust.ID(ctx, raw, row.ClientID, pair.Nonce, token.AccessToken, true)
		if err != nil {
			return tokens{}, identity.Access{}, err
		}
		if id.Issuer != row.Issuer || id.Subject != row.Subject || id.SID != row.SID {
			return tokens{}, identity.Access{}, identity.ErrInvalid
		}
	}
	return tokens{
		Access: token.AccessToken, Refresh: token.RefreshToken, Nonce: pair.Nonce,
		Scope: access.Scope, ExpiresAt: access.ExpiresAt,
	}, access, nil
}
