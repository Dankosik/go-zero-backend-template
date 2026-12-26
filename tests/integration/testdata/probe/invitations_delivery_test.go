//go:build integration

package probe_test

import (
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
)

func TestInvitationEnqueueFailure(t *testing.T) {
	c := invitationClient(t)
	c.ready(t)
	db := invitationAdmin(t)
	permissions := []string{"INSERT (email) ON app.invitations", "INSERT ON app.request_receipt", "INSERT (args) ON app.river_job"}
	var hasMail bool
	if err := db.QueryRow(t.Context(), "SELECT to_regclass('app.mail_deliveries') IS NOT NULL").Scan(&hasMail); err != nil {
		t.Fatal("cannot inspect delivery schema")
	}
	if hasMail {
		permissions = append(permissions, "INSERT (send_by) ON app.mail_deliveries")
	}
	for _, permission := range permissions {
		execSQL(t, db, "REVOKE "+permission+" FROM invitations_app")
		t.Cleanup(func() { execCleanupSQL(t, db, "GRANT "+permission+" TO invitations_app") })
		c.request(t.Context(), "/livez", "", "").expect(t, 200, "")
		c.request(t.Context(), "/readyz", "", "").expect(t, 503, "unavailable")
		c.request(t.Context(), invitationsPath, invitationKey, invitationEmail).expect(t, 503, "dependency_unavailable")
		assertSQL(t, db, `SELECT NOT EXISTS(TABLE app.invitations) AND NOT EXISTS(TABLE app.request_receipt)
			AND NOT EXISTS(TABLE app.river_job)`)
		if hasMail {
			assertSQL(t, db, `SELECT NOT EXISTS(TABLE app.mail_deliveries)`)
		}
		execSQL(t, db, "GRANT "+permission+" TO invitations_app")
		c.request(t.Context(), "/readyz", "", "").expect(t, 200, "")
	}
}

func TestInvitationMailProvider(t *testing.T) {
	keyBytes, err := os.ReadFile("/mail/api_key")
	if err != nil {
		t.Fatal(err)
	}
	expectedKey := strings.TrimSpace(string(keyBytes))
	listener, err := net.Listen("tcp4", "127.0.0.1:9444")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	var (
		mu   sync.Mutex
		keys = map[string]string{}
	)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/emails" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+expectedKey {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
		if key == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		id, ok := keys[key]
		if !ok {
			id = fmt.Sprintf("adopt-msg-%d", len(keys)+1)
			keys[key] = id
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":%q}`, id)
	})
	t.Log("mail ready")
	t.Fatal(http.ServeTLS(listener, handler, "/mail/server.crt", "/mail/server.key"))
}
