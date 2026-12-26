//go:build integration

package probe_test

import (
	"encoding/json/v2"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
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

func TestInvitationResend(t *testing.T) {
	c := invitationClient(t)
	ctx := t.Context()
	db := invitationAdmin(t)
	id := mustCreatedID(t, c.request(ctx, invitationsPath, lostKey, invitationEmail))
	path := invitationsPath + "/" + id + "/resends"
	execSQL(t, db, "REVOKE INSERT (args) ON app.river_job FROM invitations_app")
	c.request(ctx, path, invitationKey, "").expect(t, 503, "dependency_unavailable")
	assertSQL(t, db, `SELECT NOT EXISTS(TABLE app.invitation_resends)
		AND (SELECT count(*) FROM app.request_receipt)=1
		AND (SELECT count(*) FROM app.river_job)=1
		AND (SELECT count(*) FROM app.mail_deliveries)=1`)
	execSQL(t, db, "GRANT INSERT (args) ON app.river_job TO invitations_app")
	accepted := c.request(ctx, path, invitationKey, "")
	var requestID string
	if err := db.QueryRow(ctx, `SELECT response->>'request_id' FROM app.request_receipt
		WHERE operation='invitations.resend' AND idempotency_key=$1 AND http_status=202`, invitationKey).Scan(&requestID); err != nil {
		t.Fatalf("missing resend acceptance after HTTP %d", accepted.status)
	}
	want := fmt.Sprintf(`{"invitation_id":%q,"request_id":%q}`, id, requestID)
	accepted.expect(t, 202, want)
	execSQL(t, db, "UPDATE app.team_members SET can_invite=false")
	c.request(ctx, path, invitationKey, "").expect(t, 403, "forbidden")
	execSQL(t, db, "UPDATE app.team_members SET can_invite=true")
	c.request(ctx, path, invitationKey, "").expect(t, 202, want)
	assertSQL(t, db, `SELECT (SELECT count(*) FROM app.invitations)=1
		AND (SELECT count(*) FROM app.request_receipt)=2
		AND (SELECT count(*) FROM app.river_job)=2
		AND count(*)=2 AND bool_and(source_id=$1 AND delivery_key IN ($2,$3))
		FROM app.mail_deliveries`, id, "invitation:"+id, "invitation:resend:"+requestID)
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
		var message struct {
			To []string `json:"to"`
		}
		if key == "" || json.UnmarshalRead(r.Body, &message) != nil || len(message.To) != 1 || message.To[0] != invitationEmail {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":%q}`, "adopt-"+key)
	})
	t.Log("mail ready")
	t.Fatal(http.ServeTLS(listener, handler, "/mail/server.crt", "/mail/server.key"))
}
