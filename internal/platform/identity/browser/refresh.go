package browser

import (
	"context"
	"errors"
	"net/http/httptrace"
	"strings"
	"sync/atomic"

	"golang.org/x/oauth2"

	"example.com/backend/internal/platform/identity/bearer"
)

var errNotSent = errors.New("refresh not sent")

func (s *Server) refresh(ctx context.Context, row session, pair tokens, current identity.Access) (identity.Access, error) {
	claim, cancelClaim := context.WithTimeout(ctx, s.cfg.RefreshTimeout)
	defer cancelClaim()
	tag, err := s.pool.Exec(claim, `UPDATE identity_sessions SET refreshing_until=clock_timestamp()+3*$3::interval
		WHERE cookie_hash=$1 AND version=$2 AND refreshing_until IS NULL AND `+activeSession,
		row.Hash, row.Version, s.cfg.RefreshTimeout)
	if err != nil {
		return identity.Access{}, dbErr(ctx)
	}
	if tag.RowsAffected() == 0 {
		return identity.Access{}, identity.ErrUnavailable
	}

	detached := context.WithoutCancel(ctx)
	exchange, cancelExchange := context.WithTimeout(detached, s.cfg.RefreshTimeout)
	defer cancelExchange()
	token, err := s.exchangeToken(exchange, pair)
	finish, stop := context.WithTimeout(detached, s.cfg.RefreshTimeout)
	defer stop()
	var next tokens
	var access identity.Access
	if err == nil {
		next, access, err = s.verifyRefresh(finish, row, pair, token)
	}
	switch {
	case errors.Is(err, errNotSent):
		record(finish, "refresh", "not_sent")
		tag, err := s.pool.Exec(finish, `UPDATE identity_sessions SET refreshing_until=NULL
			WHERE cookie_hash=$1 AND version=$2 AND refreshing_until IS NOT NULL AND `+activeSession, row.Hash, row.Version)
		if err != nil {
			return identity.Access{}, identity.ErrUnavailable
		}
		if tag.RowsAffected() == 0 {
			return identity.Access{}, identity.ErrInvalid
		}
		if !current.ExpiresAt.After(s.cfg.Now()) {
			return identity.Access{}, identity.ErrUnavailable
		}
		return s.verifyAccessDetached(finish, row, pair.Access)
	case errors.Is(err, identity.ErrUnavailable):
		record(finish, "refresh", "unavailable")
		if !current.ExpiresAt.After(s.cfg.Now()) {
			return s.abortOrRecoverRefresh(detached, row, identity.ErrUnavailable)
		}
		retained := pair
		retained.Refresh = ""
		return s.commitTokens(detached, finish, row, retained, func(replacement session) (identity.Access, error) {
			return s.verifyAccessDetached(finish, replacement, retained.Access)
		})
	case err != nil:
		return s.abortOrRecoverRefresh(detached, row, err)
	}

	return s.commitTokens(detached, finish, row, next, func(session) (identity.Access, error) {
		if !access.ExpiresAt.After(s.cfg.Now()) {
			return identity.Access{}, identity.ErrInvalid
		}
		return access, nil
	})
}

func (s *Server) verifyAccessDetached(ctx context.Context, row session, raw string) (identity.Access, error) {
	access, err := s.verifyAccess(ctx, row, raw)
	if errors.Is(err, context.DeadlineExceeded) {
		return identity.Access{}, identity.ErrUnavailable
	}
	return access, err
}

func (s *Server) commitTokens(detached, finish context.Context, row session, pair tokens, verify func(session) (identity.Access, error)) (identity.Access, error) {
	replacement := row
	replacement.KeyID = s.cfg.ActiveKey
	replacement.Version++
	sealed, err := s.seal(replacement, pair)
	if err != nil {
		return s.abortOrRecoverRefresh(detached, row, err)
	}
	tag, err := s.pool.Exec(finish, `UPDATE identity_sessions
		SET key_id=$3, sealed=$4, version=version+1, refreshing_until=NULL
		WHERE cookie_hash=$1 AND version=$2 AND refreshing_until IS NOT NULL AND `+activeSession,
		row.Hash, row.Version, replacement.KeyID, sealed)
	if err != nil {
		return s.abortOrRecoverRefresh(detached, row, identity.ErrUnavailable)
	}
	if tag.RowsAffected() == 0 {
		return identity.Access{}, identity.ErrInvalid
	}
	return verify(replacement)
}

func (s *Server) abortOrRecoverRefresh(detached context.Context, row session, failure error) (identity.Access, error) {
	cleanup, stop := context.WithTimeout(detached, s.cfg.RefreshTimeout)
	defer stop()
	tag, err := s.pool.Exec(cleanup, `DELETE FROM identity_sessions
		WHERE cookie_hash=$1 AND version=$2 AND refreshing_until IS NOT NULL`, row.Hash, row.Version)
	if err != nil {
		return identity.Access{}, identity.ErrUnavailable
	}
	if tag.RowsAffected() == 1 {
		return identity.Access{}, failure
	}
	confirmed, pair, err := s.read(cleanup, row.Hash)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return identity.Access{}, identity.ErrUnavailable
		}
		return identity.Access{}, err
	}
	if confirmed.Version <= row.Version {
		return identity.Access{}, identity.ErrUnavailable
	}
	return s.verifyAccessDetached(cleanup, confirmed, pair.Access)
}

func (s *Server) exchangeToken(ctx context.Context, pair tokens) (*oauth2.Token, error) {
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
				return nil, identity.ErrInvalid
			}
			return nil, identity.ErrUnavailable
		case !connected.Load():
			return nil, errNotSent
		default:
			record(ctx, "refresh", "ambiguous")
			return nil, identity.ErrInvalid
		}
	}
	return token, nil
}

func (s *Server) verifyRefresh(ctx context.Context, row session, pair tokens, token *oauth2.Token) (tokens, identity.Access, error) {
	if !strings.EqualFold(token.TokenType, "Bearer") || token.RefreshToken == "" || token.RefreshToken == pair.Refresh {
		return tokens{}, identity.Access{}, identity.ErrInvalid
	}
	access, err := s.verifyAccess(ctx, row, token.AccessToken)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return tokens{}, identity.Access{}, identity.ErrUnavailable
		}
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
		id, err := s.trust.VerifyRefreshID(ctx, raw, identity.IDBinding{
			ClientID: row.ClientID, Nonce: pair.Nonce, AccessToken: token.AccessToken,
		})
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return tokens{}, identity.Access{}, identity.ErrUnavailable
			}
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
