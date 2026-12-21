//go:build messaging

package app

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/testkit/mtls"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/adoption/invitations/internal/invitationtest"
	"example.com/backend/tests/adoption/invitations/internal/svc"

	"github.com/google/uuid"
	"github.com/zeromicro/go-zero/core/logx/logtest"
	"github.com/zeromicro/go-zero/rest"
)

func TestInvitationHTTPS(t *testing.T) {
	db := invitationtest.Start(t)
	dir := t.TempDir()
	if err := mtls.Write(dir); err != nil {
		t.Fatal(err)
	}
	c := Config{
		Server: local.Server{ListenOn: "127.0.0.1:8443", TimeoutMillis: 2000, MaxBytes: 512, MaxConcurrent: 8, ShutdownWaitMillis: 5000},
		TLS:    web.TLS{CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"},
		TeamID: uuid.NewString(),
	}
	c.Identity.Profile = identity.Profile{ClientID: "team-web", Audience: "team-api"}
	issuer := identitytest.New(t, "team-web", "team-api", "invitations.get invitations.create")
	trust, err := identity.NewTrust(identity.Config{
		Issuer: issuer.Issuer, Roots: issuer.Roots, Now: issuer.Now,
		RefreshInterval: time.Minute, MaxAge: time.Minute, Timeout: time.Second, MaxBytes: 64 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer trust.Close()
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := db.Admin.Exec(t.Context(), statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	account, id := uuid.NewString(), uuid.NewString()
	exec("INSERT INTO app.invitation_accounts VALUES ($1,'admin',$2)", issuer.Issuer, account)
	exec("INSERT INTO app.team_members (team_id,account_id,active,can_invite,can_read_invitations) VALUES ($1,$2,true,true,true)", c.TeamID, account)
	exec("INSERT INTO app.invitations (team_id,id,created_by,email) VALUES ($1,$2,$3,'alex@example.test')", c.TeamID, id, account)
	server, err := mount(t.Context(), c, trust, svc.Invitations{DB: db.App})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Routes.Stop()
	routes, err := rest.NewServerless(server.Routes)
	if err != nil {
		t.Fatal(err)
	}
	logs := logtest.NewCollector(t)
	api := httptest.NewTLSServer(http.HandlerFunc(routes.Serve))
	defer api.Close()
	const collection = "/v1/invitations"
	path := collection + "/" + id
	check := func(method, path string, status int, code string, credentials ...string) {
		t.Helper()
		var body io.Reader
		if method == "POST" {
			body = strings.NewReader("{")
		}
		req, err := http.NewRequestWithContext(t.Context(), method, api.URL+path, body)
		if err != nil {
			t.Fatal(err)
		}
		if method == "POST" {
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", `"30000000-0000-4000-8000-000000000001"`)
		}
		for _, token := range credentials {
			req.Header.Add("Authorization", "Bearer "+token)
		}
		before := strings.Count(logs.String(), "bearer authentication")
		res, err := api.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		wantChecks := 1
		if path == "/readyz" || path == "/livez" {
			wantChecks = 0
		}
		if got := strings.Count(logs.String(), "bearer authentication") - before; got != wantChecks {
			t.Fatalf("%s %s: %d authentication events, want %d", method, path, got, wantChecks)
		}
		challenge, allow := "", ""
		if status == 401 {
			challenge = "Bearer"
		}
		if status == 405 {
			allow = "POST"
		}
		if res.StatusCode != status || res.Header.Get("Cache-Control") != "no-store" ||
			res.Header.Get("WWW-Authenticate") != challenge || res.Header.Get("Allow") != allow {
			t.Fatalf("%s %s: status=%d, challenge=%q, allow=%q, want %d/%q/%q", method, path, res.StatusCode, res.Header.Get("WWW-Authenticate"), res.Header.Get("Allow"), status, challenge, allow)
		}
		if status >= 400 {
			var problem struct {
				Code   string
				Status int
			}
			if json.Unmarshal(data, &problem) != nil || problem.Code != code || problem.Status != status ||
				res.Header.Get("Content-Type") != "application/problem+json" {
				t.Fatalf("%s %s: expected %d %s, got %d %s", method, path, status, code, problem.Status, problem.Code)
			}
		} else if status == 200 && wantChecks == 1 {
			var item struct{ ID, Email string }
			if json.Unmarshal(data, &item) != nil || item.ID != id || item.Email != "alex@example.test" {
				t.Fatal("verified author did not receive their invitation")
			}
		}
	}
	token := issuer.Access(t, "admin", "session", "team-api")
	check("GET", "/readyz", 200, "")
	check("POST", collection, 401, "unauthorized")
	check("POST", collection, 401, "unauthorized", token, token)
	check("POST", collection, 401, "unauthorized", issuer.Access(t, "admin", "session", "elsewhere"))
	check("POST", collection, 401, "unauthorized", issuer.SignAccess(t, map[string]any{"sub": "admin", "iat": issuer.Now().Unix() - 120, "exp": issuer.Now().Unix() - 1}))
	check("POST", collection, 403, "forbidden", issuer.SignAccess(t, map[string]any{"sub": "admin", "scope": "invitations.get"}))
	check("POST", collection, 400, "invalid_request", token)
	check("GET", "/missing", 401, "unauthorized")
	check("GET", "/%6civez", 401, "unauthorized")
	check("GET", "/alias/../readyz", 401, "unauthorized")
	check("GET", collection, 401, "unauthorized")
	check("GET", collection, 403, "forbidden", issuer.SignAccess(t, map[string]any{"sub": "admin", "scope": "invitations.create"}))
	check("GET", "/missing", 404, "not_found", token)
	check("GET", collection, 405, "method_not_allowed", token)
	check("GET", path, 403, "forbidden", issuer.Access(t, "unknown", "session", "team-api"))
	check("GET", path, 200, "", token)
	exec("REVOKE SELECT ON app.invitation_accounts FROM invitations_app")
	check("GET", "/readyz", 503, "unavailable")
	check("GET", "/livez", 200, "")
	check("GET", path, 503, "dependency_unavailable", token)
	exec("GRANT SELECT ON app.invitation_accounts TO invitations_app")
	check("GET", "/readyz", 200, "")
	issuer.Down(true)
	issuer.Advance(time.Minute)
	check("GET", "/readyz", 503, "unavailable")
	check("GET", "/livez", 200, "")
	check("GET", path, 503, "dependency_unavailable", token)
	check("GET", collection, 503, "dependency_unavailable", token)
	issuer.Down(false)
	issuer.Advance(time.Minute)
	check("GET", "/readyz", 200, "")
	check("GET", path, 200, "", token)
	if strings.Contains(logs.String(), token) || strings.Contains(logs.String(), account) {
		t.Fatal("credential or account in logs")
	}
}
