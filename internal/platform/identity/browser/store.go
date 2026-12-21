package browser

import (
	"context"
	"crypto/rand"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/identity"
)

const sessionFields = `account_id, subject, sid, key_id, version, sealed, refreshing_until IS NOT NULL`

const activeSession = `idle_until > clock_timestamp() AND absolute_until > clock_timestamp()
	AND (refreshing_until IS NULL OR refreshing_until > clock_timestamp())`

func (s *Server) create(ctx context.Context, previous []byte, account uuid.UUID, id identity.Identity, access identity.Access, rawAccess, refresh, nonce string) (string, error) {
	cookie := rand.Text()
	row := s.session(cookie)
	row.Account, row.Subject, row.SID = account, id.Subject, id.SID
	row.KeyID, row.Version = s.cfg.ActiveKey, 1
	if id.Issuer != row.Issuer || !row.matches(access) || refresh == "" {
		return "", identity.ErrInvalid
	}
	if !access.HasScope(s.cfg.Scope) {
		return "", ErrForbidden
	}
	sealed, err := s.seal(row, tokens{
		Access: rawAccess, Refresh: refresh, Nonce: nonce, Scope: access.Scope,
	})
	if err != nil {
		return "", err
	}
	tag, err := s.pool.Exec(ctx, `WITH previous AS (
			DELETE FROM identity_sessions WHERE cookie_hash=$1 AND issuer=$4 AND client_id=$5 RETURNING 1
		)
		INSERT INTO identity_sessions (cookie_hash, account_id, issuer, client_id, subject, sid, key_id, sealed, idle_until, absolute_until)
		SELECT $2, $3, $4, $5, $6, $7, $8, $9, statement_timestamp()+$10::interval, statement_timestamp()+$11::interval
		WHERE $1::bytea IS NULL OR EXISTS (SELECT FROM previous)`,
		previous, row.Hash, account, row.Issuer, row.ClientID, id.Subject, id.SID, row.KeyID, sealed, s.cfg.IdleTTL, s.cfg.AbsoluteTTL)
	if err != nil {
		return "", identity.ErrUnavailable
	}
	if tag.RowsAffected() == 0 {
		return "", identity.ErrInvalid
	}
	return cookie, nil
}

func (s *Server) read(ctx context.Context, cookie string) (session, tokens, bool, error) {
	row := s.session(cookie)
	var sealed []byte
	var pending bool
	err := s.pool.QueryRow(ctx, `SELECT `+sessionFields+` FROM identity_sessions
		WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3 AND `+activeSession, row.Hash, row.Issuer, row.ClientID).
		Scan(&row.Account, &row.Subject, &row.SID, &row.KeyID, &row.Version, &sealed, &pending)
	if errors.Is(err, pgx.ErrNoRows) {
		return session{}, tokens{}, false, identity.ErrInvalid
	}
	if err != nil {
		return session{}, tokens{}, false, identity.ErrUnavailable
	}
	pair, err := s.open(row, sealed)
	return row, pair, pending, err
}

func (s *Server) revoke(ctx context.Context, cookie string) (string, error) {
	row := s.session(cookie)
	var sealed []byte
	var pending bool
	err := s.pool.QueryRow(ctx, `DELETE FROM identity_sessions WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3
		RETURNING `+sessionFields, row.Hash, row.Issuer, row.ClientID).
		Scan(&row.Account, &row.Subject, &row.SID, &row.KeyID, &row.Version, &sealed, &pending)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", identity.ErrUnavailable
	}
	pair, err := s.open(row, sealed)
	if err != nil || pending || pair.Refresh == "" {
		record(ctx, "revocation", "unavailable")
		return "", nil
	}
	return pair.Refresh, nil
}

func (s *Server) revokeSID(ctx context.Context, id identity.Identity) error {
	var mismatch bool
	err := s.pool.QueryRow(ctx, `WITH mismatch AS (
			SELECT FROM identity_sessions WHERE issuer=$1 AND client_id=$2 AND sid=$3 AND $4<>'' AND subject<>$4
		), revoked AS (
			DELETE FROM identity_sessions WHERE issuer=$1 AND client_id=$2 AND sid=$3 AND NOT EXISTS (SELECT FROM mismatch)
		)
		SELECT EXISTS (SELECT FROM mismatch)`, id.Issuer, s.cfg.ClientID, id.SID, id.Subject).Scan(&mismatch)
	if err != nil {
		return identity.ErrUnavailable
	}
	if mismatch {
		return identity.ErrInvalid
	}
	return nil
}

func (s *Server) PruneSessions(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM identity_sessions WHERE NOT (`+activeSession+`)`)
	if err != nil {
		return identity.ErrUnavailable
	}
	return nil
}
