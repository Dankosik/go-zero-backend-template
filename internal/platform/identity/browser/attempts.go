package browser

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"time"

	"example.com/backend/internal/platform/identity"

	"github.com/jackc/pgx/v5"
	"golang.org/x/oauth2"
)

const bindingCookie = "__Host-authorization"

type attempt struct {
	state    string
	nonce    string
	verifier string
	previous []byte
}

func setCookie(w http.ResponseWriter, name, value string) {
	c := http.Cookie{Name: name, Value: value, Path: "/", HttpOnly: true, Secure: true, SameSite: http.SameSiteStrictMode}
	if name == bindingCookie {
		c.SameSite = http.SameSiteLaxMode
	}
	if value == "" {
		c.MaxAge = -1
	}
	http.SetCookie(w, &c)
}

func (s *Server) begin(w http.ResponseWriter, r *http.Request, previous string, signingOut bool) (attempt, error) {
	a := attempt{state: rand.Text()}
	if !signingOut {
		a.nonce = rand.Text()
		a.verifier = oauth2.GenerateVerifier()
	}
	binding := rand.Text()
	var prior []byte
	if cookies := r.CookiesNamed(bindingCookie); len(cookies) == 1 {
		prior = cookieHash(cookies[0].Value)
	}
	var previousHash []byte
	if previous != "" {
		previousHash = cookieHash(previous)
	}
	_, err := s.pool.Exec(r.Context(), `
		WITH superseded AS (DELETE FROM identity_attempts WHERE binding_hash=$1)
		INSERT INTO identity_attempts
		  (state_hash,binding_hash,issuer,client_id,origin,signing_out,previous,verifier,nonce,expires_at)
		VALUES ($2,$3,$4,$5,$6,$7,
		        (SELECT cookie_hash FROM identity_sessions
		         WHERE cookie_hash=$8 AND issuer=$4 AND client_id=$5 AND `+activeSession+`),
		        $9,$10,clock_timestamp()+$11::interval)`,
		prior, cookieHash(a.state), cookieHash(binding), s.trust.Issuer(), s.cfg.ClientID, s.cfg.Origin,
		signingOut, previousHash, a.verifier, a.nonce, s.cfg.AttemptTTL)
	if err != nil {
		return attempt{}, identity.ErrUnavailable
	}
	http.SetCookie(w, &http.Cookie{Name: bindingCookie, Value: binding, Path: "/", Secure: true, HttpOnly: true,
		SameSite: http.SameSiteLaxMode, MaxAge: max(1, int(s.cfg.AttemptTTL/time.Second))})
	return a, nil
}

func (s *Server) claim(r *http.Request, state string) (attempt, error) {
	cookies := r.CookiesNamed(bindingCookie)
	if state == "" || len(cookies) != 1 || cookies[0].Value == "" {
		return attempt{}, identity.ErrInvalid
	}
	a := attempt{state: state}
	err := s.pool.QueryRow(r.Context(), `
		UPDATE identity_attempts SET claimed=true
		WHERE state_hash=$1 AND binding_hash=$2 AND issuer=$3 AND client_id=$4 AND origin=$5
		  AND NOT signing_out AND NOT claimed AND expires_at>clock_timestamp()
		RETURNING verifier,nonce,previous`,
		cookieHash(state), cookieHash(cookies[0].Value), s.trust.Issuer(), s.cfg.ClientID, s.cfg.Origin).
		Scan(&a.verifier, &a.nonce, &a.previous)
	if errors.Is(err, pgx.ErrNoRows) {
		return attempt{}, identity.ErrInvalid
	}
	if err != nil {
		return attempt{}, identity.ErrUnavailable
	}
	return a, nil
}

func (s *Server) consumeLogout(r *http.Request, state string) error {
	cookies := r.CookiesNamed(bindingCookie)
	if state == "" || len(cookies) != 1 || cookies[0].Value == "" {
		return identity.ErrInvalid
	}
	tag, err := s.pool.Exec(r.Context(), `
		DELETE FROM identity_attempts
		WHERE state_hash=$1 AND binding_hash=$2 AND issuer=$3 AND client_id=$4 AND origin=$5
		  AND signing_out AND NOT claimed AND expires_at>clock_timestamp()`,
		cookieHash(state), cookieHash(cookies[0].Value), s.trust.Issuer(), s.cfg.ClientID, s.cfg.Origin)
	if err != nil {
		return identity.ErrUnavailable
	}
	if tag.RowsAffected() != 1 {
		return identity.ErrInvalid
	}
	return nil
}

func (s *Server) PruneAttempts(ctx context.Context) error {
	if s == nil || s.pool == nil {
		return identity.ErrUnavailable
	}
	for {
		tag, err := s.pool.Exec(ctx, `WITH batch AS (
				SELECT state_hash FROM identity_attempts
				WHERE expires_at<=clock_timestamp()
				LIMIT $1
				FOR UPDATE SKIP LOCKED
			)
			DELETE FROM identity_attempts USING batch
			WHERE identity_attempts.state_hash=batch.state_hash`, pruneBatch)
		if err != nil {
			return identity.ErrUnavailable
		}
		if tag.RowsAffected() < pruneBatch {
			return nil
		}
	}
}
