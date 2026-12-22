package browser

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
)

const pruneBatch = 1000

const sessionFields = `account_id, subject, sid, key_id, version, sealed, refreshing_until IS NOT NULL`

const activeSession = `idle_until > clock_timestamp() AND absolute_until > clock_timestamp()
	AND (refreshing_until IS NULL OR refreshing_until > clock_timestamp())`

const readyQuery = `SELECT NOT pg_is_in_recovery()
	AND NOT current_setting('transaction_read_only')::boolean
	AND has_table_privilege('identity_sessions', 'SELECT')
	AND has_table_privilege('identity_sessions', 'INSERT')
	AND has_table_privilege('identity_sessions', 'UPDATE')
	AND has_table_privilege('identity_sessions', 'DELETE')
	AND has_table_privilege('identity_attempts', 'SELECT')
	AND has_table_privilege('identity_attempts', 'INSERT')
	AND has_table_privilege('identity_attempts', 'UPDATE')
	AND has_table_privilege('identity_attempts', 'DELETE')
	AND NOT EXISTS (SELECT cookie_hash, account_id, issuer, client_id, subject, sid, key_id, sealed, idle_until, absolute_until, version, refreshing_until FROM identity_sessions WHERE false)
	AND NOT EXISTS (SELECT state_hash, binding_hash, issuer, client_id, origin, signing_out, previous, verifier, nonce, claimed, expires_at FROM identity_attempts WHERE false)`

func Ready(ctx context.Context, pool *pgxpool.Pool) bool {
	if pool == nil {
		return false
	}
	var ok bool
	err := pool.QueryRow(ctx, readyQuery).Scan(&ok)
	return err == nil && ok
}

func prevLock(issuer, clientID string, sessionHash []byte) (int32, int32) {
	h := sha256.New()
	h.Write([]byte("prev\x00" + issuer + "\x00" + clientID + "\x00"))
	h.Write(sessionHash)
	sum := h.Sum(nil)
	return int32(binary.BigEndian.Uint32(sum[:4])), int32(binary.BigEndian.Uint32(sum[4:8])) //nolint:gosec // G115: bit-preserving advisory lock key
}

func sidLock(issuer, clientID, sid string) int64 {
	sum := sha256.Sum256([]byte(issuer + "\x00" + clientID + "\x00" + sid))
	return int64(binary.BigEndian.Uint64(sum[:8])) //nolint:gosec // G115: bit-preserving advisory lock key
}

func scanSession(r pgx.Row, dst *session) ([]byte, bool, error) {
	var sealed []byte
	var pending bool
	err := r.Scan(&dst.Account, &dst.Subject, &dst.SID, &dst.KeyID, &dst.Version, &sealed, &pending)
	return sealed, pending, err
}

func (s *Server) create(ctx context.Context, a attempt, account uuid.UUID, id identity.Principal, access identity.Access, rawAccess, refresh string) (string, error) {
	cookie := rand.Text()
	row := s.session(cookie)
	row.Account, row.Subject, row.SID = account, id.Subject, id.SID
	row.KeyID, row.Version = s.cfg.ActiveKey, 1
	sealed, err := s.seal(row, tokens{
		Access: rawAccess, Refresh: refresh, Nonce: a.nonce, Scope: access.Scope, ExpiresAt: access.ExpiresAt,
	})
	if err != nil {
		return "", err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", dbErr(ctx)
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	if len(a.previousSessionHash) > 0 {
		k1, k2 := prevLock(row.Issuer, row.ClientID, a.previousSessionHash)
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, k1, k2); err != nil {
			return "", dbErr(ctx)
		}
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, sidLock(row.Issuer, row.ClientID, row.SID)); err != nil {
		return "", dbErr(ctx)
	}
	tag, err := tx.Exec(ctx, `WITH consumed AS (
			DELETE FROM identity_attempts
			WHERE state_hash=$12 AND claimed AND NOT signing_out AND expires_at>clock_timestamp()
			RETURNING 1
		), superseded AS (
			DELETE FROM identity_attempts
			WHERE $1::bytea IS NOT NULL AND previous=$1 AND issuer=$4 AND client_id=$5 AND state_hash<>$12 AND EXISTS (SELECT FROM consumed)
		), previous AS (
			DELETE FROM identity_sessions
			WHERE cookie_hash=$1 AND issuer=$4 AND client_id=$5 AND EXISTS (SELECT FROM consumed)
		)
		INSERT INTO identity_sessions (cookie_hash, account_id, issuer, client_id, subject, sid, key_id, sealed, idle_until, absolute_until)
		SELECT $2, $3, $4, $5, $6, $7, $8, $9, statement_timestamp()+$10::interval, statement_timestamp()+$11::interval
		WHERE EXISTS (SELECT FROM consumed)`,
		a.previousSessionHash, row.Hash, account, row.Issuer, row.ClientID, id.Subject, id.SID, row.KeyID, sealed, s.cfg.IdleTTL, s.cfg.AbsoluteTTL, cookieHash(a.state))
	if err != nil {
		return "", dbErr(ctx)
	}
	if tag.RowsAffected() == 0 {
		return "", identity.ErrInvalid
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return "", dbErr(ctx)
	}
	return cookie, nil
}

func (s *Server) read(ctx context.Context, hash []byte) (session, tokens, error) {
	row := s.sessionByHash(hash)
	sealed, pending, err := scanSession(s.pool.QueryRow(ctx, `SELECT `+sessionFields+` FROM identity_sessions
		WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3 AND `+activeSession, row.Hash, row.Issuer, row.ClientID), &row)
	if errors.Is(err, pgx.ErrNoRows) {
		return session{}, tokens{}, identity.ErrInvalid
	}
	if err != nil {
		return session{}, tokens{}, dbErr(ctx)
	}
	if pending {
		return session{}, tokens{}, identity.ErrUnavailable
	}
	pair, err := s.open(row, sealed)
	return row, pair, err
}

func (s *Server) deleteSession(ctx context.Context, cookie, priorBinding string, returnTokens bool) (session, []byte, bool, bool, error) {
	var bindingHash []byte
	if priorBinding != "" {
		bindingHash = cookieHash(priorBinding)
	}
	if cookie == "" {
		if bindingHash != nil {
			if _, err := s.pool.Exec(ctx, `DELETE FROM identity_attempts WHERE binding_hash=$1`, bindingHash); err != nil {
				return session{}, nil, false, false, dbErr(ctx)
			}
		}
		return session{}, nil, false, false, nil
	}
	row := s.session(cookie)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return session{}, nil, false, false, dbErr(ctx)
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	k1, k2 := prevLock(row.Issuer, row.ClientID, row.Hash)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`, k1, k2); err != nil {
		return session{}, nil, false, false, dbErr(ctx)
	}
	if _, err := tx.Exec(ctx, `WITH target AS (
			SELECT state_hash FROM identity_attempts
			WHERE (previous=$1 AND issuer=$2 AND client_id=$3)
			   OR ($4::bytea IS NOT NULL AND binding_hash=$4)
			ORDER BY state_hash
			FOR UPDATE
		)
		DELETE FROM identity_attempts USING target
		WHERE identity_attempts.state_hash=target.state_hash`,
		row.Hash, row.Issuer, row.ClientID, bindingHash); err != nil {
		return session{}, nil, false, false, dbErr(ctx)
	}
	var sealed []byte
	var pending bool
	found := true
	if returnTokens {
		sealed, pending, err = scanSession(tx.QueryRow(ctx,
			`DELETE FROM identity_sessions WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3 RETURNING `+sessionFields,
			row.Hash, row.Issuer, row.ClientID), &row)
		if errors.Is(err, pgx.ErrNoRows) {
			found = false
			err = nil
		}
	} else {
		_, err = tx.Exec(ctx, `DELETE FROM identity_sessions WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3`,
			row.Hash, row.Issuer, row.ClientID)
	}
	if err != nil {
		return session{}, nil, false, false, dbErr(ctx)
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return session{}, nil, false, false, dbErr(ctx)
	}
	return row, sealed, pending, found, nil
}

func (s *Server) revoke(ctx context.Context, cookie, priorBinding string) (string, bool, error) {
	row, sealed, pending, found, err := s.deleteSession(ctx, cookie, priorBinding, true)
	if err != nil || !found {
		return "", false, err
	}
	pair, err := s.open(row, sealed)
	if err != nil || pending || pair.Refresh == "" {
		return "", true, nil //nolint:nilerr // unreadable or pending vault state triggers re-authentication
	}
	return pair.Refresh, false, nil
}

func (s *Server) deleteSessionOnly(ctx context.Context, cookie, priorBinding string) error {
	_, _, _, _, err := s.deleteSession(ctx, cookie, priorBinding, false)
	return err
}

func (s *Server) revokeSID(ctx context.Context, id identity.Principal) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return dbErr(ctx)
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, sidLock(id.Issuer, s.cfg.ClientID, id.SID)); err != nil {
		return dbErr(ctx)
	}
	var mismatch bool
	err = tx.QueryRow(ctx, `WITH mismatch AS (
			SELECT FROM identity_sessions WHERE issuer=$1 AND client_id=$2 AND sid=$3 AND $4<>'' AND subject<>$4
		), revoked AS (
			DELETE FROM identity_sessions WHERE issuer=$1 AND client_id=$2 AND sid=$3 AND NOT EXISTS (SELECT FROM mismatch)
		)
		SELECT EXISTS (SELECT FROM mismatch)`, id.Issuer, s.cfg.ClientID, id.SID, id.Subject).Scan(&mismatch)
	if err != nil {
		return dbErr(ctx)
	}
	if mismatch {
		return identity.ErrInvalid
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return dbErr(ctx)
	}
	return nil
}

func PruneSessions(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return fmt.Errorf("prune identity sessions: pool is nil: %w", identity.ErrUnavailable)
	}
	for {
		tag, err := pool.Exec(ctx, `WITH batch AS (
				SELECT cookie_hash FROM identity_sessions
				WHERE NOT (`+activeSession+`)
				LIMIT $1
				FOR UPDATE SKIP LOCKED
			)
			DELETE FROM identity_sessions USING batch
			WHERE identity_sessions.cookie_hash=batch.cookie_hash`, pruneBatch)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return fmt.Errorf("prune identity sessions: %w", identity.ErrUnavailable)
		}
		if tag.RowsAffected() < pruneBatch {
			return nil
		}
	}
}
