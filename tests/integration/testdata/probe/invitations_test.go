//go:build integration

package probe_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/probe"
)

const (
	invitationsPath = "/v1/invitations"
	invitationEmail = "guest@example.test"
	invitationKey   = "30000000-0000-4000-8000-000000000001"
	lostKey         = "30000000-0000-4000-8000-000000000002"
	team            = "10000000-0000-4000-8000-000000000001"
	author          = "20000000-0000-4000-8000-000000000001"
)

func TestInvitationIssuer(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:9443")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /realms/test/protocol/openid-connect/certs", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, "/issuer/keys")
	})
	t.Log("issuer ready")
	t.Fatal(http.ServeTLS(listener, mux, "/issuer/server.crt", "/issuer/server.key"))
}

type invitationsClient struct {
	http  *http.Client
	token string
	base  string
}

func invitationClient(t *testing.T) *invitationsClient {
	t.Helper()
	return invitationClientAt(t, "https://127.0.0.1:8443", "/run/probe/token")
}

func invitationClientAt(t *testing.T, base, tokenFile string) *invitationsClient {
	t.Helper()
	ca, err := os.ReadFile("/run/probe/api.crt")
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		t.Fatal("invalid API authority")
	}
	token, err := os.ReadFile(tokenFile)
	if err != nil || len(token) == 0 {
		t.Fatal("missing test credential")
	}
	client := &http.Client{
		Timeout:       4 * time.Second,
		Transport:     &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	t.Cleanup(client.CloseIdleConnections)
	return &invitationsClient{http: client, token: string(token), base: base}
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
	base := c.base
	if base == "" {
		base = "https://127.0.0.1:8443"
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, strings.NewReader(body))
	if err != nil {
		return reply{err: err}
	}
	if strings.HasPrefix(path, invitationsPath) && c.token != "" {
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
	if c.token != "" && strings.Contains(string(res.Body), c.token) {
		return reply{err: errors.New("response disclosed the bearer token")}
	}
	if res.Status == 401 && res.Header.Get("WWW-Authenticate") != "Bearer" {
		return reply{err: errors.New("missing Bearer challenge")}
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
		if err != nil || id == uuid.Nil() || id.String() != created.ID || created.ID == key {
			return reply{err: errors.New("invalid invitation ID")}
		}
	} else if res.Header.Get("Location") != "" {
		return reply{err: errors.New("unexpected Location")}
	}
	return reply{status: res.Status, body: strings.TrimSpace(string(res.Body)), header: res.Header}
}

func (c *invitationsClient) ready(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	var last reply
	_, _ = backoff.Retry(ctx, func() (struct{}, error) {
		r := c.request(ctx, "/readyz", "", "")
		last = r
		if r.status == 200 {
			return struct{}{}, nil
		}
		if r.status != 0 && (r.status != 503 || r.err != nil) {
			return struct{}{}, backoff.Permanent(errors.New("unexpected readyz response"))
		}
		return struct{}{}, errors.New("not ready")
	}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	last.expect(t, 200, "")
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

func TestInvitationTLS(t *testing.T) {
	c := invitationClient(t)
	c.ready(t)
	invalid := invitationsClient{http: c.http, token: probe.Marker}
	invalid.request(t.Context(), invitationsPath, invitationKey, invitationEmail).expect(t, 401, "unauthorized")
	const address = "127.0.0.1:8443"
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+address+invitationsPath, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	probe.Mark(req)
	res := probe.SendWith(c.http, req, 8192)
	if res.Err != nil || res.Status != 400 || res.Header.Get("Location") != "" {
		t.Fatalf("expected a plaintext rejection without redirect, got HTTP %d (%T)", res.Status, res.Err)
	}
	dialer := &net.Dialer{Timeout: 2 * time.Second}
	tr, ok := c.http.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("unexpected transport type %T", c.http.Transport)
	}
	roots := tr.TLSClientConfig.RootCAs
	legacy, err := tls.DialWithDialer(dialer, "tcp", address, &tls.Config{RootCAs: roots, MaxVersion: tls.VersionTLS12})
	if err == nil {
		legacy.Close()
		t.Fatal("HTTPS negotiated TLS 1.2")
	}
	conn, err := tls.DialWithDialer(dialer, "tcp", address, &tls.Config{RootCAs: roots, ServerName: "wrong.test"})
	if conn != nil {
		conn.Close()
	}
	if _, ok := errors.AsType[x509.HostnameError](err); !ok {
		t.Fatalf("expected TLS hostname rejection, got %v", err)
	}
	c.request(t.Context(), "/readyz", "", "").expect(t, 200, "")
}

func TestInvitationCreate(t *testing.T) {
	c := invitationClient(t)
	c.ready(t)
	ctx := t.Context()
	admin := invitationAdmin(t)
	anonymous := invitationsClient{http: c.http}
	anonymous.request(ctx, invitationsPath, invitationKey, invitationEmail).expect(t, 401, "unauthorized")
	c.request(ctx, invitationsPath, "", invitationEmail).expect(t, 400, "invalid_request")
	c.request(ctx, invitationsPath, invitationKey, "invalid").expect(t, 400, "invalid_request")
	c.request(ctx, invitationsPath, invitationKey, "guest+alias@example.test").expect(t, 403, "forbidden")
	c.request(ctx, invitationsPath, invitationKey, "guest@outside.test").expect(t, 403, "forbidden")
	body := fmt.Sprintf(`{"email":%q,"source":"portal"}`, invitationEmail)
	body += strings.Repeat(" ", 512-len(body))
	c.send(ctx, invitationsPath, invitationKey, body+" ").expect(t, 413, "too_large")
	assertSQL(t, admin, "SELECT NOT EXISTS(SELECT FROM app.invitations) AND NOT EXISTS(SELECT FROM app.request_receipt)")
	r := c.send(ctx, invitationsPath, invitationKey, body)
	var created struct {
		ID string `json:"id"`
	}
	if r.err != nil || r.status != 201 || json.Unmarshal([]byte(r.body), &created) != nil {
		t.Fatalf("creation failed: HTTP %d (%T)", r.status, r.err)
	}
	assertSQL(t, admin, "SELECT (SELECT count(*)=1 FROM app.invitations) AND (SELECT count(*)=1 FROM app.request_receipt)")
	checkDecision(t, admin, invitationKey, created.ID)
	assertSQL(t, admin, `SELECT count(*)=1 AND bool_and(ssl) FROM pg_stat_activity JOIN pg_stat_ssl USING(pid)
		WHERE usename='invitations_app'`)
	c.request(ctx, invitationsPath+"/"+invitationKey, "", "").expect(t, 404, "not_found")
}

func checkDecision(t *testing.T, admin *pgx.Conn, key, id string) {
	t.Helper()
	assertSQL(t, admin, `SELECT count(*)=1 AND bool_and(i.id=$1 AND i.email=$2 AND i.team_id=$3 AND i.created_by=$4
		AND NOT i.access_revoked AND r.operation='invitations.create' AND r.comparison_version=1 AND r.intent=to_jsonb(i.email)
		AND r.response_version=1 AND r.http_status=201 AND r.response=jsonb_build_object('id',i.id))
		FROM app.request_receipt r JOIN app.invitations i ON i.id::text=r.response->>'id'
			AND i.team_id=r.tenant_id AND i.created_by=r.principal_id
		WHERE r.idempotency_key=$5`, id, invitationEmail, team, author, key)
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
	admin := invitationAdmin(t)
	execSQL(t, admin, "UPDATE app.team_members SET active=false")
	c.request(t.Context(), invitationsPath+"/"+invitationID(t), "", "").expect(t, 403, "forbidden")
	c.request(t.Context(), invitationsPath, "", "invalid").expect(t, 403, "forbidden")
	execSQL(t, admin, "UPDATE app.team_members SET active=true,can_invite=false")
	c.readOriginal(t)
	c.request(t.Context(), invitationsPath, invitationKey, invitationEmail).expect(t, 403, "forbidden")
	execSQL(t, admin, "UPDATE app.team_members SET can_invite=true")
	assertSQL(t, admin, "SELECT (SELECT count(*)=1 FROM app.invitations) AND (SELECT count(*)=1 FROM app.request_receipt)")
}

func TestInvitationScope(t *testing.T) {
	c := invitationClient(t)
	admin := invitationAdmin(t)
	path := invitationsPath + "/" + invitationID(t)
	execSQL(t, admin, "UPDATE app.invitations SET created_by=gen_random_uuid()")
	c.request(t.Context(), path, "", "").expect(t, 404, "not_found")
	execSQL(t, admin, "UPDATE app.invitations SET created_by=$1, team_id=gen_random_uuid()", author)
	c.request(t.Context(), path, "", "").expect(t, 404, "not_found")
	execSQL(t, admin, "UPDATE app.invitations SET team_id=$1", team)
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
	for n, grant := range []string{"INSERT(created_by)", "INSERT(id)", "SELECT(email)"} {
		execSQL(t, admin, "REVOKE "+grant+" ON app.invitations FROM invitations_app")
		if err := app.Ping(ctx); err != nil {
			t.Fatal("expected a reachable database after revocation")
		}
		c.request(ctx, "/livez", "", "").expect(t, 200, "")
		c.request(ctx, "/readyz", "", "").expect(t, 503, "unavailable")
		if strings.HasPrefix(grant, "INSERT") {
			c.readOriginal(t)
			c.request(ctx, invitationsPath, uuid.New().String(), invitationEmail).expect(t, 503, "dependency_unavailable")
		} else {
			c.request(ctx, invitationsPath+"/"+invitationID(t), "", "").expect(t, 503, "dependency_unavailable")
		}
		assertSQL(t, admin, "SELECT count(*)=$1 AND (SELECT count(*)=$1 FROM app.request_receipt) FROM app.invitations", n+1)
		execSQL(t, admin, "GRANT "+grant+" ON app.invitations TO invitations_app")
		c.request(ctx, "/readyz", "", "").expect(t, 200, "")
		c.readOriginal(t)
		c.createAnother(t, admin)
	}
}

func (c *invitationsClient) createAnother(t *testing.T, admin *pgx.Conn) {
	t.Helper()
	key := uuid.New().String()
	r := c.request(t.Context(), invitationsPath, key, invitationEmail)
	if r.status != 201 || r.err != nil {
		t.Fatalf("expected new write, got HTTP %d (%T)", r.status, r.err)
	}
	assertSQL(t, admin, "SELECT count(*)=1 FROM app.request_receipt WHERE idempotency_key=$1", key)
}

func TestInvitationOffline(t *testing.T) {
	c := invitationClient(t)
	ctx := t.Context()
	c.request(ctx, "/livez", "", "").expect(t, 200, "")
	c.request(ctx, "/readyz", "", "").expect(t, 503, "unavailable")
	c.request(ctx, invitationsPath+"/"+invitationID(t), "", "").expect(t, 503, "dependency_unavailable")
	c.request(ctx, invitationsPath, uuid.New().String(), invitationEmail).expect(t, 503, "dependency_unavailable")
}

func TestInvitationRestored(t *testing.T) {
	c := invitationClient(t)
	c.ready(t)
	c.readOriginal(t)
	admin := invitationAdmin(t)
	assertSQL(t, admin, "SELECT count(*)=4 FROM app.invitations")
	checkDecision(t, admin, invitationKey, invitationID(t))
	c.createAnother(t, admin)
}
