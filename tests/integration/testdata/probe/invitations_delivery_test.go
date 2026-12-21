//go:build integration

package probe_test

import "testing"

func TestInvitationEnqueueFailure(t *testing.T) {
	c := invitationClient(t)
	c.ready(t)
	db := invitationAdmin(t)
	permission := "INSERT (args) ON app.river_job"
	effect := "app.invitation_dispatch"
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
