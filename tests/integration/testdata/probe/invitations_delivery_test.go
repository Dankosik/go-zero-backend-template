//go:build integration

package probe_test

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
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
	permission := "INSERT (args) ON app.river_job"
	effect := "app.mail_deliveries"
	var publication bool
	if err := db.QueryRow(t.Context(), "SELECT to_regclass('app.outbox_publication') IS NOT NULL").Scan(&publication); err != nil {
		t.Fatal("cannot inspect delivery schema")
	}
	if publication {
		permission = "INSERT (binding) ON app.outbox_publication"
		effect = "app.outbox_publication"
	}
	execSQL(t, db, "REVOKE "+permission+" FROM invitations_app")
	c.request(t.Context(), "/livez", "", "").expect(t, 200, "")
	c.request(t.Context(), "/readyz", "", "").expect(t, 503, "unavailable")
	c.request(t.Context(), invitationsPath, invitationKey, invitationEmail).expect(t, 503, "dependency_unavailable")
	assertSQL(t, db, `SELECT NOT EXISTS(TABLE app.invitations) AND NOT EXISTS(TABLE app.request_receipt)
		AND NOT EXISTS(TABLE app.river_job) AND NOT EXISTS(TABLE `+effect+")")
	execSQL(t, db, "GRANT "+permission+" TO invitations_app")
	c.request(t.Context(), "/readyz", "", "").expect(t, 200, "")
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
		mu    sync.Mutex
		seen  = make(map[string][32]byte)
		ids   = make(map[string]string)
		count = 0
	)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /emails", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+expectedKey || r.Header.Get("User-Agent") == "" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"statusCode":401,"name":"missing_api_key"}`))
			return
		}
		idemKey := r.Header.Get("Idempotency-Key")
		raw, err := io.ReadAll(r.Body)
		if err != nil || idemKey == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var payload struct {
			To      []string `json:"to"`
			Subject string   `json:"subject"`
			Text    string   `json:"text"`
			HTML    string   `json:"html"`
		}
		if json.Unmarshal(raw, &payload) != nil || len(payload.To) != 1 || payload.Subject == "" || payload.Text == "" || payload.HTML == "" {
			w.WriteHeader(http.StatusUnprocessableEntity)
			return
		}
		sum := sha256.Sum256(raw)
		mu.Lock()
		defer mu.Unlock()
		if old, ok := seen[idemKey]; ok {
			if old != sum {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"statusCode":409,"name":"invalid_idempotent_request"}`))
				return
			}
			w.Header().Set("Idempotent-Replayed", "true")
			_, _ = fmt.Fprintf(w, `{"id":%q}`, ids[idemKey])
			return
		}
		count++
		id := fmt.Sprintf("adopt-msg-%d", count)
		seen[idemKey] = sum
		ids[idemKey] = id
		_, _ = fmt.Fprintf(w, `{"id":%q}`, id)
	})
	t.Log("mail ready")
	t.Fatal(http.ServeTLS(listener, mux, "/mail/server.crt", "/mail/server.key"))
}
