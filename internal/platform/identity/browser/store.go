package browser

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
)

const (
	pruneBatch    = 1000
	activeSession = `idle_until > clock_timestamp() AND absolute_until > clock_timestamp()`
	readyQuery    = `SELECT NOT pg_is_in_recovery()
		AND NOT current_setting('transaction_read_only')::boolean
		AND has_table_privilege('identity_sessions', 'SELECT')
		AND has_table_privilege('identity_sessions', 'INSERT')
		AND has_table_privilege('identity_sessions', 'UPDATE')
		AND has_table_privilege('identity_sessions', 'DELETE')
		AND NOT EXISTS (SELECT cookie_hash, account_id, issuer, client_id, subject, sid, idle_until, absolute_until FROM identity_sessions WHERE false)`
)

type idleDeadlineMode bool

const (
	leaveIdleDeadline  idleDeadlineMode = false
	extendIdleDeadline idleDeadlineMode = true
)

// Ready reports whether pool can read and mutate the identity_sessions schema on a primary node.
func Ready(ctx context.Context, pool *pgxpool.Pool) bool {
	if pool == nil {
		return false
	}
	var ok bool
	err := pool.QueryRow(ctx, readyQuery).Scan(&ok)
	return err == nil && ok
}

type sessionRow struct {
	account uuid.UUID
	subject string
}

func cookieHash(cookie string) []byte {
	sum := sha256.Sum256([]byte(cookie))
	return sum[:]
}

// sidLock returns the transaction lock key shared by session creation and revocation
// for the same issuer, client, and SID.
func sidLock(issuer, clientID, sid string) int64 {
	sum := sha256.Sum256([]byte(issuer + "\x00" + clientID + "\x00" + sid))
	return int64(binary.BigEndian.Uint64(sum[:8])) //nolint:gosec // G115: bit-preserving advisory lock key
}

func (s *Server) createSession(ctx context.Context, previousHash []byte, account uuid.UUID, id identity.Principal) (string, error) {
	cookie := rand.Text()
	err := s.withSIDTransaction(ctx, id, func(tx pgx.Tx) error {
		if len(previousHash) > 0 {
			if _, err := tx.Exec(ctx, `DELETE FROM identity_sessions WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3`,
				previousHash, id.Issuer, s.cfg.ClientID); err != nil {
				return dbErr(ctx)
			}
		}
		if _, err := tx.Exec(ctx, `INSERT INTO identity_sessions (cookie_hash, account_id, issuer, client_id, subject, sid, idle_until, absolute_until)
		VALUES ($1, $2, $3, $4, $5, $6, statement_timestamp()+$7::interval, statement_timestamp()+$8::interval)`,
			cookieHash(cookie), account, id.Issuer, s.cfg.ClientID, id.Subject, id.SID, s.cfg.IdleTTL, s.cfg.AbsoluteTTL); err != nil {
			return dbErr(ctx)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return cookie, nil
}

func (s *Server) loadSession(ctx context.Context, cookie string, mode idleDeadlineMode) (sessionRow, error) {
	const columns = `account_id, subject`
	var result pgx.Row
	if mode == extendIdleDeadline {
		result = s.pool.QueryRow(ctx, `UPDATE identity_sessions
			SET idle_until=LEAST(absolute_until, clock_timestamp()+$4::interval)
			WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3 AND `+activeSession+`
			RETURNING `+columns,
			cookieHash(cookie), s.trust.Issuer(), s.cfg.ClientID, s.cfg.IdleTTL)
	} else {
		result = s.pool.QueryRow(ctx, `SELECT `+columns+` FROM identity_sessions
			WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3 AND `+activeSession,
			cookieHash(cookie), s.trust.Issuer(), s.cfg.ClientID)
	}
	var row sessionRow
	err := result.Scan(&row.account, &row.subject)
	if errors.Is(err, pgx.ErrNoRows) {
		return sessionRow{}, identity.ErrInvalid
	}
	if err != nil {
		return sessionRow{}, dbErr(ctx)
	}
	return row, nil
}

func (s *Server) deleteSession(ctx context.Context, cookie string) error {
	if cookie == "" {
		return nil
	}
	if _, err := s.pool.Exec(ctx, `DELETE FROM identity_sessions WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3`,
		cookieHash(cookie), s.trust.Issuer(), s.cfg.ClientID); err != nil {
		return dbErr(ctx)
	}
	return nil
}

func (s *Server) revokeSID(ctx context.Context, id identity.Principal) error {
	return s.withSIDTransaction(ctx, id, func(tx pgx.Tx) error {
		var mismatch bool
		err := tx.QueryRow(ctx, `WITH mismatch AS (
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
		return nil
	})
}

// withSIDTransaction classifies database errors before rollback can delay the return
// past request cancellation. work returns its own classified errors.
func (s *Server) withSIDTransaction(ctx context.Context, id identity.Principal, work func(pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return dbErr(ctx)
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, sidLock(id.Issuer, s.cfg.ClientID, id.SID)); err != nil {
		return dbErr(ctx)
	}
	if err := work(tx); err != nil {
		return err
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return dbErr(ctx)
	}
	return nil
}

// PruneSessions deletes expired identity_sessions rows in bounded batches.
func PruneSessions(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return fmt.Errorf("prune identity sessions: pool is nil: %w", identity.ErrUnavailable)
	}
	const query = `WITH batch AS (
			SELECT cookie_hash FROM identity_sessions
			WHERE NOT (` + activeSession + `)
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		DELETE FROM identity_sessions USING batch
		WHERE identity_sessions.cookie_hash=batch.cookie_hash`
	for {
		tag, err := pool.Exec(ctx, query, pruneBatch)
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
