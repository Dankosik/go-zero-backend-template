//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"uuid"

	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/invitations/internal/handler"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/internal/types"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

const (
	collection = "/v1/invitations"
	key        = `"30000000-0000-4000-8000-000000000001"`
	email      = "alex@example.test"
	payload    = `{"email":"alex@example.test"}`
	missingID  = "2155b307-ffc6-4d60-90e6-dfc62701be85"
)

type observedBody struct {
	io.ReadCloser
	reads *atomic.Int32
}

func (b observedBody) Read(p []byte) (int, error) {
	b.reads.Add(1)
	return b.ReadCloser.Read(p)
}

func mountInvitations(t *testing.T, service *svc.ServiceContext, ready func(context.Context) bool, reads *atomic.Int32) *httptest.Server {
	t.Helper()
	cfg := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", MaxConcurrent: 2, MaxBytes: service.MaxBytes, TimeoutMillis: 2000}
	server, err := web.NewNoStore("invitations", cfg, ready)
	check(t, err)
	t.Cleanup(server.Routes.Stop)
	handler.RegisterHandlers(server.Routes, service)
	router, err := rest.NewServerless(server.Routes)
	check(t, err)
	s := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = observedBody{r.Body, reads}
		router.Serve(w, r)
	}))
	s.Start()
	return s
}

func request(t *testing.T, s *httptest.Server, method, path, body string) *http.Request {
	t.Helper()
	r, err := http.NewRequestWithContext(t.Context(), method, s.URL+path, strings.NewReader(body))
	check(t, err)
	if method == "POST" {
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", key)
	}
	return r
}

func post(t *testing.T, s *httptest.Server, body string) *http.Request {
	t.Helper()
	return request(t, s, "POST", collection, body)
}

type reply struct {
	header http.Header
	body   []byte
	closed bool
}

func send(t *testing.T, s *httptest.Server, r *http.Request, status int, code string) reply {
	t.Helper()
	res, err := s.Client().Do(r)
	check(t, err)
	return checkResponse(t, res, status, code)
}

func checkResponse(t *testing.T, res *http.Response, status int, code string) reply {
	t.Helper()
	r := res.Request
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != status {
		t.Fatalf("%s %s: got %d %s %v, want %d %s", r.Method, r.URL.Path, res.StatusCode, body, err, status, code)
	}
	h := res.Header
	protected := strings.HasPrefix(r.URL.Path, collection)
	if protected && !slices.Equal(h.Values("Cache-Control"), []string{"no-store"}) {
		t.Fatal("protected response permits caching")
	}
	if status < 400 {
		if protected && h.Get("Content-Type") != "application/json; charset=utf-8" {
			t.Fatalf("success headers: %v", h)
		}
		return reply{h, body, res.Close}
	}
	if h.Get("Content-Type") != "application/problem+json" || len(h.Values("Location")) != 0 {
		t.Fatalf("unsafe problem: %v %s", h, body)
	}
	wire := fmt.Sprint(h) + string(body)
	if id, err := idempotency.Key(r.Header); err == nil && strings.Contains(wire, id) {
		t.Fatal("echoed the operation key")
	}
	if strings.Contains(wire, "second@example.test") || strings.Contains(wire, "guest@outside.test") {
		t.Fatal("echoed the recipient")
	}
	for _, private := range []string{email, "alex@outside.test", strings.Trim(key, `"`), "app.invitations", "app.team_members", "action_denied", "resource_denied", "replay_denied", "source_unavailable", "source_timeout", "missing_caller"} {
		if strings.Contains(wire, private) {
			t.Fatal("private invitation data in the public problem")
		}
	}
	target := strings.TrimPrefix(r.URL.Path, collection+"/")
	if _, err := uuid.Parse(target); err == nil && strings.Contains(wire, target) {
		t.Fatal("echoed the requested invitation ID")
	}
	if status == 401 && h.Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("challenge: %v", h)
	}
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
		Title  string `json:"title"`
	}
	if json.Unmarshal(body, &problem, json.RejectUnknownMembers(true)) != nil || problem.Status != status || problem.Code != code || problem.Title != problemTitle(status, code) {
		t.Fatalf("got problem %s, want %d %s", body, status, code)
	}
	return reply{h, body, res.Close}
}

func problemTitle(status int, code string) string {
	switch code {
	case "dependency_unavailable":
		return "A dependency is unavailable"
	case "idempotency_payload_mismatch":
		return "The operation key is bound to another request"
	case "outcome_unknown":
		return "Retry only the original request with the same operation key"
	default:
		return http.StatusText(status)
	}
}

func create(t *testing.T, s *httptest.Server, r *http.Request) string {
	t.Helper()
	res := send(t, s, r, 201, "")
	var created types.Created
	if err := json.Unmarshal(res.body, &created, json.RejectUnknownMembers(true)); err != nil {
		t.Fatal(err)
	}
	id, err := uuid.Parse(created.ID)
	if err != nil || id == uuid.Nil() || created.ID != id.String() || !slices.Equal(res.header.Values("Location"), []string{collection + "/" + created.ID}) {
		t.Fatalf("invalid creation: %v %s", res.header, res.body)
	}
	return created.ID
}

func (res reply) hides(t *testing.T, id string) {
	t.Helper()
	wire := fmt.Sprint(res.header) + string(res.body)
	if strings.Contains(wire, id) || strings.Contains(wire, email) {
		t.Fatalf("disclosed invitation: %s", wire)
	}
}
