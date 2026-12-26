//go:build integration && typescript

package integration_test

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"example.com/backend/examples/invitations/jobs/mailapi"
)

func TestTypeScriptClient(t *testing.T) {
	site := newMailSite(t)
	api := site.serveProfile(t, mailapi.Mount())

	cmd := exec.CommandContext(t.Context(), "node", "invite.ts", api.URL)
	cmd.Dir = os.Getenv("TYPESCRIPT_DIR")
	cmd.Stdin = strings.NewReader(site.issuer.Access(t, "admin", "new-session", "team-api"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Invitations client: %v\n%s", err, out)
	}
	var ok bool
	check(t, site.Admin.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM app.invitations)=1
		AND (SELECT count(*) FROM app.request_receipt)=2 AND (SELECT count(*) FROM app.river_job)=2
		AND count(*)=2 AND count(DISTINCT source_id)=1 FROM app.mail_deliveries`).Scan(&ok))
	if !ok {
		t.Fatal("expected one invitation with one original email and one resend")
	}
}
