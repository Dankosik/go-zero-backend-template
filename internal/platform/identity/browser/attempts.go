package browser

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"time"

	"example.com/backend/internal/platform/identity/bearer"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/oauth2"
)

const bindingCookie = "__Host-authorization"

type attempt struct {
	state               string
	nonce               string
	verifier            string
	previousSessionHash []byte
}

func (s *Server) beginLogin(w http.ResponseWriter, r *http.Request, previousSession, priorBinding string) (attempt, error) {
	a := attempt{
		state:    rand.Text(),
		nonce:    rand.Text(),
		verifier: oauth2.GenerateVerifier(),
	}
	if previousSession != "" {
		a.previousSessionHash = cookieHash(previousSession)
	}
	if err := s.insertAttempt(w, r, a, priorBinding, false); err != nil {
		return attempt{}, err
	}
	return a, nil
}

func (s *Server) beginLogout(w http.ResponseWriter, r *http.Request, priorBinding string) (string, error) {
	a := attempt{state: rand.Text()}
	if err := s.insertAttempt(w, r, a, priorBinding, true); err != nil {
		return "", err
	}
	return a.state, nil
}

func (s *Server) insertAttempt(w http.ResponseWriter, r *http.Request, a attempt, priorBinding string, signingOut bool) error {
	binding := rand.Text()
	var priorBindingHash []byte
	if priorBinding != "" {
		priorBindingHash = cookieHash(priorBinding)
	}
	_, err := s.pool.Exec(r.Context(), `
		WITH superseded AS (DELETE FROM identity_attempts WHERE binding_hash=$1)
		INSERT INTO identity_attempts
		  (state_hash,binding_hash,issuer,client_id,origin,signing_out,previous,verifier,nonce,expires_at)
		VALUES ($2,$3,$4,$5,$6,$7,
		        (SELECT cookie_hash FROM identity_sessions
		         WHERE cookie_hash=$8 AND issuer=$4 AND client_id=$5 AND `+activeSession+`),
		        $9,$10,clock_timestamp()+$11::interval)`,
		priorBindingHash, cookieHash(a.state), cookieHash(binding), s.trust.Issuer(), s.cfg.ClientID, s.cfg.Origin,
		signingOut, a.previousSessionHash, a.verifier, a.nonce, s.cfg.AttemptTTL)
	if err != nil {
		return dbErr(r.Context())
	}
	c := hostCookie(bindingCookie, binding) //nolint:gosec // G124: hostCookie sets Secure, HttpOnly, and SameSite=Lax for OIDC redirect binding
	c.MaxAge = max(1, int(s.cfg.AttemptTTL/time.Second))
	http.SetCookie(w, &c)
	return nil
}

func (s *Server) claim(r *http.Request, state string) (attempt, error) {
	binding := bindingValue(r)
	if state == "" || binding == "" {
		return attempt{}, identity.ErrInvalid
	}
	a := attempt{state: state}
	err := s.pool.QueryRow(r.Context(), `
		UPDATE identity_attempts SET claimed=true
		WHERE state_hash=$1 AND binding_hash=$2 AND issuer=$3 AND client_id=$4 AND origin=$5
		  AND NOT signing_out AND NOT claimed AND expires_at>clock_timestamp()
		RETURNING verifier,nonce,previous`,
		cookieHash(state), cookieHash(binding), s.trust.Issuer(), s.cfg.ClientID, s.cfg.Origin).
		Scan(&a.verifier, &a.nonce, &a.previousSessionHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return attempt{}, identity.ErrInvalid
	}
	if err != nil {
		return attempt{}, dbErr(r.Context())
	}
	return a, nil
}

func (s *Server) consumeLogout(r *http.Request, state string) error {
	binding := bindingValue(r)
	if state == "" || binding == "" {
		return identity.ErrInvalid
	}
	tag, err := s.pool.Exec(r.Context(), `
		DELETE FROM identity_attempts
		WHERE state_hash=$1 AND binding_hash=$2 AND issuer=$3 AND client_id=$4 AND origin=$5
		  AND signing_out AND NOT claimed AND expires_at>clock_timestamp()`,
		cookieHash(state), cookieHash(binding), s.trust.Issuer(), s.cfg.ClientID, s.cfg.Origin)
	if err != nil {
		return dbErr(r.Context())
	}
	if tag.RowsAffected() != 1 {
		return identity.ErrInvalid
	}
	return nil
}

func PruneAttempts(ctx context.Context, pool *pgxpool.Pool) error {
	if pool == nil {
		return fmt.Errorf("prune identity attempts: pool is nil: %w", identity.ErrUnavailable)
	}
	for {
		tag, err := pool.Exec(ctx, `WITH batch AS (
				SELECT state_hash FROM identity_attempts
				WHERE expires_at<=statement_timestamp()
				LIMIT $1
				FOR UPDATE SKIP LOCKED
			)
			DELETE FROM identity_attempts USING batch
			WHERE identity_attempts.state_hash=batch.state_hash`, pruneBatch)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return fmt.Errorf("prune identity attempts: %w", identity.ErrUnavailable)
		}
		if tag.RowsAffected() < pruneBatch {
			return nil
		}
	}
}
