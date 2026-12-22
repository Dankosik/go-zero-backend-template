package browser

import (
	"crypto/cipher"
	"crypto/sha256"
	"encoding/json/v2"
	"time"

	"github.com/google/uuid"

	"example.com/backend/internal/platform/identity/bearer"
)

type session struct {
	Hash     []byte    `json:"Hash"`
	Account  uuid.UUID `json:"Account"`
	Issuer   string    `json:"Issuer"`
	ClientID string    `json:"ClientID"`
	Audience string    `json:"Audience"`
	Subject  string    `json:"Subject"`
	SID      string    `json:"SID"`
	KeyID    string    `json:"KeyID"`
	Version  int64     `json:"Version"`
}

type tokens struct {
	Access    string    `json:"Access"`
	Refresh   string    `json:"Refresh"`
	Nonce     string    `json:"Nonce"`
	Scope     string    `json:"Scope"`
	ExpiresAt time.Time `json:"ExpiresAt"`
}

func cookieHash(cookie string) []byte {
	hash := sha256.Sum256([]byte(cookie))
	return hash[:]
}

func (s *Server) session(cookie string) session {
	return s.sessionByHash(cookieHash(cookie))
}

func (s *Server) sessionByHash(hash []byte) session {
	return session{
		Hash: hash, Issuer: s.trust.Issuer(), ClientID: s.cfg.ClientID, Audience: s.cfg.Audience,
	}
}

func (s *Server) vault(row session) (cipher.AEAD, []byte, error) {
	aead := s.aeads[row.KeyID]
	if aead == nil {
		return nil, nil, identity.ErrUnavailable
	}
	binding, err := json.Marshal(row)
	if err != nil {
		return nil, nil, identity.ErrUnavailable
	}
	return aead, binding, nil
}

func (s *Server) seal(row session, pair tokens) ([]byte, error) {
	aead, binding, err := s.vault(row)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(pair)
	if err != nil {
		return nil, identity.ErrUnavailable
	}
	return aead.Seal(nil, nil, data, binding), nil //nolint:gosec // G407: cipher.NewGCMWithRandomNonce generates the nonce
}

func (s *Server) open(row session, sealed []byte) (tokens, error) {
	aead, binding, err := s.vault(row)
	if err != nil {
		return tokens{}, err
	}
	var pair tokens
	data, err := aead.Open(nil, nil, sealed, binding)
	if err != nil || json.Unmarshal(data, &pair) != nil {
		return tokens{}, identity.ErrUnavailable
	}
	return pair, nil
}
