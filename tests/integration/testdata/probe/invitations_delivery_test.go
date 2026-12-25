//go:build integration

package probe_test

import (
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/mailtest"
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
	defer execCleanupSQL(t, db, "GRANT "+permission+" TO invitations_app")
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
	srv := mailtest.New(expectedKey, "")
	srv.SetNextID(func(seq int) string { return fmt.Sprintf("adopt-msg-%d", seq) })
	t.Log("mail ready")
	t.Fatal(http.ServeTLS(listener, srv, "/mail/server.crt", "/mail/server.key"))
}
