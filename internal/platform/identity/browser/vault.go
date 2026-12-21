package browser

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/json"
	"time"

	"github.com/google/uuid"

	"example.com/backend/internal/platform/identity"
)

type session struct {
	Hash                       []byte
	Account                    uuid.UUID
	Issuer, ClientID, Audience string
	Subject, SID               string
	KeyID                      string
	Version                    int64
}

type tokens struct {
	Access, Refresh, Nonce string
	Scope                  string
	ExpiresAt              time.Time
}

func cookieHash(cookie string) []byte {
	hash := sha256.Sum256([]byte(cookie))
	return hash[:]
}

func (s *Server) session(cookie string) session {
	return session{
		Hash: cookieHash(cookie), Issuer: s.trust.Issuer(), ClientID: s.cfg.ClientID, Audience: s.cfg.Audience,
	}
}

func (s *Server) vault(row session) (cipher.AEAD, []byte, error) {
	block, err := aes.NewCipher(s.cfg.Keys[row.KeyID])
	if err != nil {
		return nil, nil, identity.ErrUnavailable
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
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
	return aead.Seal(nil, nil, data, binding), nil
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
