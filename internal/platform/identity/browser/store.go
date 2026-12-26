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

func sidLock(issuer, clientID, sid string) int64 {
	sum := sha256.Sum256([]byte(issuer + "\x00" + clientID + "\x00" + sid))
	return int64(binary.BigEndian.Uint64(sum[:8])) //nolint:gosec // G115: bit-preserving advisory lock key
}

func (s *Server) createSession(ctx context.Context, previousHash []byte, account uuid.UUID, id identity.Principal) (string, error) {
	cookie := rand.Text()
	batch := s.sidBatch(id)
	if len(previousHash) > 0 {
		batch.Queue(`DELETE FROM identity_sessions WHERE cookie_hash=$1 AND issuer=$2 AND client_id=$3`, previousHash, id.Issuer, s.cfg.ClientID)
	}
	batch.Queue(`INSERT INTO identity_sessions (cookie_hash, account_id, issuer, client_id, subject, sid, idle_until, absolute_until)
		VALUES ($1, $2, $3, $4, $5, $6, statement_timestamp()+$7::interval, statement_timestamp()+$8::interval)`,
		cookieHash(cookie), account, id.Issuer, s.cfg.ClientID, id.Subject, id.SID, s.cfg.IdleTTL, s.cfg.AbsoluteTTL)
	if err := s.commitSID(ctx, batch); err != nil {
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
	batch := s.sidBatch(id)
	batch.Queue(`WITH mismatch AS (
		SELECT FROM identity_sessions WHERE issuer=$1 AND client_id=$2 AND sid=$3 AND $4<>'' AND subject<>$4
	), revoked AS (
		DELETE FROM identity_sessions WHERE issuer=$1 AND client_id=$2 AND sid=$3 AND NOT EXISTS (SELECT FROM mismatch)
	)
	SELECT EXISTS (SELECT FROM mismatch)`, id.Issuer, s.cfg.ClientID, id.SID, id.Subject).QueryRow(func(row pgx.Row) error {
		var mismatch bool
		if err := row.Scan(&mismatch); err != nil {
			return err
		}
		if mismatch {
			return identity.ErrInvalid
		}
		return nil
	})
	return s.commitSID(ctx, batch)
}

func (s *Server) sidBatch(id identity.Principal) *pgx.Batch {
	var batch pgx.Batch
	batch.BeginTx(pgx.TxOptions{})
	batch.Queue(`SELECT pg_advisory_xact_lock($1)`, sidLock(id.Issuer, s.cfg.ClientID, id.SID))
	return &batch
}

func (s *Server) commitSID(ctx context.Context, batch *pgx.Batch) error {
	results := s.pool.SendBatch(ctx, batch)
	tx := results.Tx()
	defer func() {
		if tx != nil {
			_ = postgres.Rollback(ctx, tx)
		}
	}()
	if err := results.Close(); err != nil {
		if errors.Is(err, identity.ErrInvalid) {
			return identity.ErrInvalid
		}
		return dbErr(ctx)
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return dbErr(ctx)
	}
	tx = nil
	return nil
}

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
