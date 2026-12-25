package browser

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"testing"
	"time"
	"uuid"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

func newStandaloneServer(t *testing.T, clientID, clientSecret, activeKey string, keys map[string][]byte) *Server {
	t.Helper()
	trust := bearertest.NewTrustServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}, func(c *identity.Config) {
		c.MaxAge = time.Minute
		c.RefreshInterval = time.Second
	})
	pool := postgrestest.UnreachablePool(t)
	srv, err := New(Config{
		Origin:         "https://app.example.test",
		ClientID:       clientID,
		Audience:       "api",
		ClientSecret:   clientSecret,
		Scope:          "read",
		ActiveKey:      activeKey,
		Keys:           keys,
		AttemptTTL:     time.Minute,
		IdleTTL:        time.Hour,
		AbsoluteTTL:    time.Hour,
		RefreshTimeout: time.Second,
	}, trust, pool, func(context.Context, AccountQuery) (uuid.UUID, error) {
		return uuid.Nil(), ErrForbidden
	})
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

func TestValidOriginCanonicalBounds(t *testing.T) {
	for _, valid := range []string{
		"https://app.example.test",
		"https://app.example.test:443",
		"https://app.example.test:8443",
		"https://127.0.0.1:8443",
		"https://[::1]:8443",
	} {
		if !validOrigin(valid) {
			t.Errorf("validOrigin(%q) = false, want true", valid)
		}
	}
	for _, invalid := range []string{
		"",
		"http://app.example.test",
		"https://APP.EXAMPLE.TEST",
		"https://App.Example.Test:8443",
		"https://app.example.test:0443",
		"https://app.example.test:00443",
		"https://app.example.test:0",
		"https://app.example.test:65536",
		"https://app.example.test:",
		"https://[2001:DB8::1]:8443",
		"https://app.example.test/",
		"https://app.example.test/path",
		"https://user@app.example.test",
		"https://*.example.test",
		"https://app.example.test%2f",
		"https://[0:0::1]:8443",
		"https://0.0.0.0",
		"https://[::]:8443",
		"https://[::ffff:127.0.0.1]:8443",
		"https://224.0.0.1:8443",
		"https://bad_host",
		"https://app.example.test.",
		"https://-bad.example.test",
	} {
		if validOrigin(invalid) {
			t.Errorf("validOrigin(%q) = true, want false", invalid)
		}
	}
}

func TestVaultSealOpenAADRotationAndUnknownKey(t *testing.T) {
	key1 := bytes.Repeat([]byte{0x11}, 32)
	key2 := bytes.Repeat([]byte{0x22}, 32)
	srv := newStandaloneServer(t, "web-client", "secret", "k2", map[string][]byte{"k1": key1, "k2": key2})

	accountID := uuid.New()
	row := session{
		Hash:     cookieHash("cookie-raw-token"),
		Account:  accountID,
		Issuer:   srv.trust.Issuer(),
		ClientID: "web-client",
		Audience: "api",
		Subject:  "user-1",
		SID:      "sid-1",
		KeyID:    "k1",
		Version:  1,
	}
	want := tokens{
		Access:    "access-secret-1",
		Refresh:   "refresh-secret-1",
		Nonce:     "nonce-1",
		Scope:     "openid read",
		ExpiresAt: time.Unix(1700000000, 0).UTC(),
	}

	sealed1, err := srv.seal(row, want)
	if err != nil {
		t.Fatalf("seal(k1) = %v", err)
	}
	sealed2, err := srv.seal(row, want)
	if err != nil {
		t.Fatalf("second seal(k1) = %v", err)
	}
	if bytes.Equal(sealed1, sealed2) {
		t.Fatal("seal reused nonce across calls")
	}
	if bytes.Contains(sealed1, []byte(want.Access)) || bytes.Contains(sealed1, []byte(want.Refresh)) {
		t.Fatal("sealed blob leaked plaintext tokens")
	}

	got, err := srv.open(row, sealed1)
	if err != nil {
		t.Fatalf("open(k1) under rotated active key k2 = %v", err)
	}
	if got != want {
		t.Fatalf("open(k1) = %+v, want %+v", got, want)
	}

	rotatedRow := row
	rotatedRow.KeyID = "k2"
	rotatedRow.Version = 2
	sealedK2, err := srv.seal(rotatedRow, want)
	if err != nil {
		t.Fatalf("seal(k2) = %v", err)
	}
	if openedK2, err := srv.open(rotatedRow, sealedK2); err != nil || openedK2 != want {
		t.Fatalf("open(k2) = (%+v, %v), want %+v", openedK2, err, want)
	}

	for name, mutate := range map[string]func(*session){
		"hash":      func(r *session) { r.Hash = cookieHash("other-cookie") },
		"account":   func(r *session) { r.Account = uuid.New() },
		"issuer":    func(r *session) { r.Issuer += "/other" },
		"client_id": func(r *session) { r.ClientID = "other-client" },
		"audience":  func(r *session) { r.Audience = "other-api" },
		"subject":   func(r *session) { r.Subject = "other-user" },
		"sid":       func(r *session) { r.SID = "other-sid" },
		"key_id":    func(r *session) { r.KeyID = "k2" },
		"version":   func(r *session) { r.Version = 2 },
	} {
		t.Run("aad_mismatch/"+name, func(t *testing.T) {
			tampered := row
			mutate(&tampered)
			if opened, err := srv.open(tampered, sealed1); !errors.Is(err, identity.ErrUnavailable) || opened != (tokens{}) {
				t.Fatalf("open with tampered %s = (%+v, %v), want ErrUnavailable", name, opened, err)
			}
		})
	}

	corrupted := bytes.Clone(sealed1)
	corrupted[len(corrupted)-1] ^= 0xff
	if _, err := srv.open(row, corrupted); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("open(corrupted) = %v, want ErrUnavailable", err)
	}

	unknownKeyRow := row
	unknownKeyRow.KeyID = "retired-key"
	if _, err := srv.seal(unknownKeyRow, want); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("seal(unknown key) = %v, want ErrUnavailable", err)
	}
	if _, err := srv.open(unknownKeyRow, sealed1); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("open(unknown key) = %v, want ErrUnavailable", err)
	}
}

func TestRevokeAuthEscapesBasicCredentials(t *testing.T) {
	const (
		clientID     = "web+client/id=1"
		clientSecret = "sec+ret/val=2&3"
	)
	gotAuth := make(chan string, 1)
	trust := bearertest.NewTrustServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/realms/test/protocol/openid-connect/revoke" {
			gotAuth <- r.Header.Get("Authorization")
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}, func(c *identity.Config) {
		c.MaxAge = time.Minute
		c.RefreshInterval = time.Second
	})
	pool := postgrestest.UnreachablePool(t)
	srv, err := New(Config{
		Origin:         "https://app.example.test",
		ClientID:       clientID,
		Audience:       "api",
		ClientSecret:   clientSecret,
		Scope:          "read",
		ActiveKey:      "k1",
		Keys:           map[string][]byte{"k1": bytes.Repeat([]byte{0x33}, 32)},
		AttemptTTL:     time.Minute,
		IdleTTL:        time.Hour,
		AbsoluteTTL:    time.Hour,
		RefreshTimeout: time.Second,
	}, trust, pool, func(context.Context, AccountQuery) (uuid.UUID, error) {
		return uuid.Nil(), ErrForbidden
	})
	if err != nil {
		t.Fatal(err)
	}
	srv.revokeRefresh(t.Context(), "refresh-token")
	wantHeader := "Basic " + base64.StdEncoding.EncodeToString([]byte("web%2Bclient%2Fid%3D1:sec%2Bret%2Fval%3D2%263"))
	select {
	case got := <-gotAuth:
		if got != wantHeader {
			t.Fatalf("Authorization = %q, want %q", got, wantHeader)
		}
	default:
		t.Fatal("revocation request was not sent")
	}
	if srv.cfg.ClientSecret != "" {
		t.Fatalf("cfg.ClientSecret was not scrubbed after New: %q", srv.cfg.ClientSecret)
	}
}
