//go:build data

package probe_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/probe"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	invitationsPath = "/v1/invitations"
	invitationEmail = "guest@example.test"
	invitationKey   = "30000000-0000-4000-8000-000000000001"
)

type invitationsClient struct {
	http  *http.Client
	token string
}

func invitationClient(t *testing.T) *invitationsClient {
	t.Helper()
	ca, err := os.ReadFile("/run/probe/api.crt")
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		t.Fatal("invalid API authority")
	}
	token, err := os.ReadFile("/run/probe/token")
	if err != nil || len(token) == 0 {
		t.Fatal("missing test credential")
	}
	client := &http.Client{
		Timeout:       4 * time.Second,
		Transport:     &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	t.Cleanup(client.CloseIdleConnections)
	return &invitationsClient{client, string(token)}
}

func (c *invitationsClient) request(ctx context.Context, path, key, email string) reply {
	body := ""
	if email != "" {
		body = fmt.Sprintf(`{"email":%q}`, email)
	}
	return c.send(ctx, path, key, body)
}

func (c *invitationsClient) send(ctx context.Context, path, key, body string) reply {
	method := http.MethodGet
	if body != "" {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, "https://127.0.0.1:8443"+path, strings.NewReader(body))
	if err != nil {
		return reply{err: err}
	}
	if strings.HasPrefix(path, invitationsPath) {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", `"`+key+`"`)
	}
	res := probe.SendWith(c.http, req, 8192)
	if res.Err != nil {
		return reply{status: res.Status, err: res.Err}
	}
	if res.Status == 201 {
		var created struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(res.Body, &created, json.RejectUnknownMembers(true)) != nil ||
			res.Header.Get("Location") != invitationsPath+"/"+created.ID || res.Header.Get("Cache-Control") != "no-store" {
			return reply{err: errors.New("invalid creation response")}
		}
		id, err := uuid.Parse(created.ID)
		if err != nil || id == uuid.Nil || id.String() != created.ID || created.ID == key {
			return reply{err: errors.New("invalid invitation ID")}
		}
	} else if res.Header.Get("Location") != "" {
		return reply{err: errors.New("unexpected Location")}
	}
	return reply{res.Status, strings.TrimSpace(string(res.Body)), nil}
}

func (c *invitationsClient) ready(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	for {
		r := c.request(ctx, "/readyz", "", "")
		if r.status == 200 || r.status != 0 && (r.status != 503 || r.err != nil) || ctx.Err() != nil {
			r.expect(t, 200, "")
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func invitationAdmin(t *testing.T) *pgx.Conn {
	t.Helper()
	db, err := login(t.Context(), "invitations", "postgres")
	if err != nil {
		t.Fatalf("observer login failed: %s", sqlState(err))
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = db.Close(ctx)
	})
	return db
}

func TestInvitationCreate(t *testing.T) {
	c := invitationClient(t)
	c.ready(t)
	ctx := t.Context()
	admin := invitationAdmin(t)
	c.request(ctx, invitationsPath, "", invitationEmail).expect(t, 400, "invalid_request")
	c.request(ctx, invitationsPath, invitationKey, "invalid").expect(t, 400, "invalid_request")
	c.request(ctx, invitationsPath, invitationKey, "guest+alias@example.test").expect(t, 400, "invalid_request")
	c.request(ctx, invitationsPath, invitationKey, "guest@outside.test").expect(t, 403, "forbidden")
	body := fmt.Sprintf(`{"email":%q}`, invitationEmail)
	body += strings.Repeat(" ", 512-len(body))
	c.send(ctx, invitationsPath, invitationKey, body+" ").expect(t, 413, "too_large")
	assertSQL(t, admin, "SELECT NOT EXISTS(SELECT FROM app.invitation)")
	r := c.send(ctx, invitationsPath, invitationKey, body)
	var created struct {
		ID string `json:"id"`
	}
	if r.err != nil || r.status != 201 || json.Unmarshal([]byte(r.body), &created) != nil {
		t.Fatalf("creation failed: HTTP %d (%T)", r.status, r.err)
	}
	assertSQL(t, admin, `SELECT count(*)=1 AND bool_and(id=$1 AND request_key=$2 AND email=$3
		AND tenant_id='one' AND principal_id='alex') FROM app.invitation`, created.ID, invitationKey, invitationEmail)
	assertSQL(t, admin, `SELECT count(*)=1 AND bool_and(ssl) FROM pg_stat_activity JOIN pg_stat_ssl USING(pid)
		WHERE usename='invitations_app'`)
	c.request(ctx, invitationsPath+"/"+invitationKey, "", "").expect(t, 404, "not_found")
}

func invitationID(t *testing.T) string {
	t.Helper()
	id, err := os.ReadFile("/run/probe/id")
	if err != nil || len(id) != 36 {
		t.Fatal("missing committed ID")
	}
	return string(id)
}

func (c *invitationsClient) readOriginal(t *testing.T) {
	t.Helper()
	id := invitationID(t)
	c.request(t.Context(), invitationsPath+"/"+id, "", "").expect(t, 200, fmt.Sprintf(`{"id":%q,"email":%q}`, id, invitationEmail))
}

func TestInvitationRead(t *testing.T) {
	c := invitationClient(t)
	c.ready(t)
	c.readOriginal(t)
}

func TestInvitationDenied(t *testing.T) {
	c := invitationClient(t)
	c.request(t.Context(), invitationsPath+"/"+invitationID(t), "", "").expect(t, 403, "forbidden")
	c.request(t.Context(), invitationsPath, uuid.NewString(), invitationEmail).expect(t, 403, "forbidden")
	assertSQL(t, invitationAdmin(t), "SELECT count(*)=1 FROM app.invitation")
}

func TestInvitationScope(t *testing.T) {
	invitationClient(t).request(t.Context(), invitationsPath+"/"+invitationID(t), "", "").expect(t, 404, "not_found")
}

func TestInvitationGrants(t *testing.T) {
	c := invitationClient(t)
	admin := invitationAdmin(t)
	app, err := login(t.Context(), "invitations", "invitations_app")
	if err != nil {
		t.Fatal("expected application login")
	}
	ctx := t.Context()
	defer app.Close(ctx)
	for n, grant := range []string{"INSERT(principal_id)", "INSERT(id)", "SELECT(tenant_id)"} {
		execSQL(t, admin, "REVOKE "+grant+" ON app.invitation FROM invitations_app")
		if err := app.Ping(ctx); err != nil {
			t.Fatal("expected a reachable database after revocation")
		}
		c.request(ctx, "/livez", "", "").expect(t, 200, "")
		c.request(ctx, "/readyz", "", "").expect(t, 503, "unavailable")
		if strings.HasPrefix(grant, "INSERT") {
			c.readOriginal(t)
			c.request(ctx, invitationsPath, uuid.NewString(), invitationEmail).expect(t, 503, "dependency_unavailable")
		} else {
			c.request(ctx, invitationsPath+"/"+invitationID(t), "", "").expect(t, 503, "dependency_unavailable")
		}
		assertSQL(t, admin, "SELECT count(*)=$1 FROM app.invitation", n+1)
		execSQL(t, admin, "GRANT "+grant+" ON app.invitation TO invitations_app")
		c.request(ctx, "/readyz", "", "").expect(t, 200, "")
		c.readOriginal(t)
		c.createAnother(t, admin)
	}
}

func (c *invitationsClient) createAnother(t *testing.T, admin *pgx.Conn) {
	t.Helper()
	key := uuid.NewString()
	r := c.request(t.Context(), invitationsPath, key, invitationEmail)
	if r.status != 201 || r.err != nil {
		t.Fatalf("expected new write, got HTTP %d (%T)", r.status, r.err)
	}
	assertSQL(t, admin, "SELECT count(*)=1 FROM app.invitation WHERE request_key=$1", key)
}

func TestInvitationOffline(t *testing.T) {
	c := invitationClient(t)
	ctx := t.Context()
	c.request(ctx, "/livez", "", "").expect(t, 200, "")
	c.request(ctx, "/readyz", "", "").expect(t, 503, "unavailable")
	c.request(ctx, invitationsPath+"/"+invitationID(t), "", "").expect(t, 503, "dependency_unavailable")
	c.request(ctx, invitationsPath, uuid.NewString(), invitationEmail).expect(t, 503, "dependency_unavailable")
}

func TestInvitationRestored(t *testing.T) {
	c := invitationClient(t)
	c.ready(t)
	c.readOriginal(t)
	admin := invitationAdmin(t)
	assertSQL(t, admin, "SELECT count(*)=4 FROM app.invitation")
	c.createAnother(t, admin)
}
