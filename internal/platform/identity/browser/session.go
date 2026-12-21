package browser

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"example.com/backend/internal/platform/identity"
)

func (row session) matches(access identity.Access) bool {
	return access.Issuer == row.Issuer && access.Subject == row.Subject && access.ClientID == row.ClientID &&
		(access.SID == "" || access.SID == row.SID)
}

func (s *Server) verifyAccess(ctx context.Context, row session, raw string) (identity.Access, error) {
	access, err := s.trust.Access(ctx, raw, identity.Profile{ClientID: row.ClientID, Audience: row.Audience})
	if err != nil {
		return identity.Access{}, err
	}
	if !row.matches(access) {
		return identity.Access{}, identity.ErrInvalid
	}
	if !access.HasScope(s.cfg.Scope) {
		return identity.Access{}, ErrForbidden
	}
	return access, nil
}

func (s *Server) load(ctx context.Context, cookie string, touch bool) (uuid.UUID, identity.Access, error) {
	row, pair, pending, err := s.read(ctx, cookie)
	if err != nil {
		return uuid.Nil, identity.Access{}, err
	}
	if pending {
		return uuid.Nil, identity.Access{}, identity.ErrUnavailable
	}
	var access identity.Access
	if s.cfg.Now().Before(pair.ExpiresAt) {
		access, err = s.verifyAccess(ctx, row, pair.Access)
	} else {
		err = identity.ErrExpired
	}
	if pair.Refresh != "" && (errors.Is(err, identity.ErrExpired) ||
		err == nil && !access.ExpiresAt.After(s.cfg.Now().Add(s.cfg.RefreshBefore))) {
		if err := s.trust.Ready(ctx); err != nil {
			return uuid.Nil, identity.Access{}, err
		}
		access, err = s.refresh(ctx, cookie, row, pair, access)
	}
	if err != nil {
		return uuid.Nil, identity.Access{}, err
	}
	if touch {
		tag, err := s.pool.Exec(ctx, `UPDATE identity_sessions
			SET idle_until=LEAST(absolute_until, clock_timestamp()+$2::interval)
			WHERE cookie_hash=$1 AND `+activeSession, row.Hash, s.cfg.IdleTTL)
		if err != nil {
			return uuid.Nil, identity.Access{}, identity.ErrUnavailable
		}
		if tag.RowsAffected() == 0 {
			return uuid.Nil, identity.Access{}, identity.ErrInvalid
		}
	}
	return row.Account, access, nil
}
