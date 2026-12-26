//go:build integration && typescript

package integration_test

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestTypeScriptClient(t *testing.T) {
	site := newSite(t)
	api := site.mount(t, site.App, site.team)
	defer api.Close()

	cmd := exec.CommandContext(t.Context(), "node", "invite.ts", api.URL)
	cmd.Dir = os.Getenv("TYPESCRIPT_DIR")
	cmd.Stdin = strings.NewReader(site.issuer.Access(t, "admin", "new-session", "team-api"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Invitations client: %v\n%s", err, out)
	}
	site.count(t, 1)
}
