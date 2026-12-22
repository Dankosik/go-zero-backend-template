package handler_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/zeromicro/go-zero/core/logx/logtest"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/invitations/internal/handler"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/internal/types"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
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

type actorKey struct{}

func authenticate(next http.HandlerFunc) http.HandlerFunc {
	actors := map[string]svc.Actor{
		"Bearer admin":          {TenantID: "one", PrincipalID: "alex"},
		"Bearer refreshed":      {TenantID: "one", PrincipalID: "alex"},
		"Bearer colleague":      {TenantID: "one", PrincipalID: "pat"},
		"Bearer another-tenant": {TenantID: "two", PrincipalID: "alex"},
		"Bearer reader":         {TenantID: "one", PrincipalID: "reader"},
		"Bearer writer":         {TenantID: "one", PrincipalID: "writer"},
		"Bearer unavailable":    {TenantID: "one", PrincipalID: "unavailable"},
	}
	return func(w http.ResponseWriter, r *http.Request) {
		who, ok := actors[r.Header.Get("Authorization")]
		if !ok || len(r.Header.Values("Authorization")) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			web.Problem(w, http.StatusUnauthorized)
			return
		}
		next(w, r.WithContext(context.WithValue(r.Context(), actorKey{}, who)))
	}
}

func authorize(ctx context.Context, action svc.Action) (svc.Actor, error) {
	who, ok := ctx.Value(actorKey{}).(svc.Actor)
	if !ok {
		return svc.Actor{}, svc.ErrForbidden
	}
	switch {
	case who.PrincipalID == "unavailable":
		return svc.Actor{}, svc.ErrDependencyUnavailable
	case who.PrincipalID == "reader" && action == svc.CreateInvitation, who.PrincipalID == "writer" && action == svc.GetInvitation:
		return svc.Actor{}, svc.ErrForbidden
	default:
		return who, nil
	}
}

type model struct {
	mu                    sync.Mutex
	records               map[idempotency.Scope]types.Invitation
	active                map[idempotency.Scope]string
	revoked               string
	checkQuota            func(context.Context) error
	commitErr             error
	creates, gets, checks int
	bodyReads             atomic.Int32
}

func (m *model) create(ctx context.Context, who svc.Actor, key, email string) (types.Created, idempotency.Outcome, error) {
	scope := idempotency.Scope{PrincipalID: who.PrincipalID, TenantID: who.TenantID, Operation: string(svc.CreateInvitation), Key: key}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.creates++
	if saved, ok := m.records[scope]; ok {
		if saved.ID == m.revoked {
			return types.Created{}, "", svc.ErrReplayDenied
		}
		if saved.Email != email {
			return types.Created{}, "", idempotency.ErrMismatch
		}
		return types.Created{ID: saved.ID}, idempotency.OutcomeReplayed, nil
	}
	if running, ok := m.active[scope]; ok {
		if running != email {
			return types.Created{}, "", idempotency.ErrMismatch
		}
		return types.Created{}, "", svc.ErrInProgress
	}

	m.active[scope] = email
	m.checks++
	check := m.checkQuota
	m.mu.Unlock()
	err := check(ctx)
	m.mu.Lock()
	delete(m.active, scope)
	if err != nil {
		return types.Created{}, "", err
	}
	if m.commitErr != nil {
		return types.Created{}, "", m.commitErr
	}
	id := uuid.NewString()
	m.records[scope] = types.Invitation{ID: id, Email: email}
	return types.Created{ID: id}, idempotency.OutcomeCreated, nil
}

func (m *model) get(_ context.Context, who svc.Actor, id string) (types.Invitation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gets++
	for scope, invitation := range m.records {
		if invitation.ID == id {
			if id == m.revoked || scope.TenantID != who.TenantID || scope.PrincipalID != who.PrincipalID {
				return types.Invitation{}, svc.ErrForbidden
			}
			return invitation, nil
		}
	}
	return types.Invitation{}, svc.ErrNotFound
}

func (m *model) expect(t *testing.T, creates, gets, checks, records int) {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.creates != creates || m.gets != gets || m.checks != checks || len(m.records) != records {
		t.Fatalf("creates, gets, quota checks, records = %d %d %d %d, want %d %d %d %d", m.creates, m.gets, m.checks, len(m.records), creates, gets, checks, records)
	}
}

type observedBody struct {
	io.ReadCloser
	reads *atomic.Int32
}

func (b observedBody) Read(p []byte) (int, error) {
	b.reads.Add(1)
	return b.ReadCloser.Read(p)
}

func startServer(t *testing.T) (*httptest.Server, *model) {
	t.Helper()
	return startServerWithLimit(t, 4096)
}

func startServerWithLimit(t *testing.T, maxBytes int64) (*httptest.Server, *model) {
	t.Helper()
	m := &model{
		records:    make(map[idempotency.Scope]types.Invitation),
		active:     make(map[idempotency.Scope]string),
		checkQuota: func(ctx context.Context) error { return ctx.Err() },
	}
	service := &svc.ServiceContext{
		MaxBytes:  maxBytes,
		Auth:      authenticate,
		Authorize: authorize,
		Create:    m.create,
		Get:       m.get,
	}
	return mountInvitations(t, service, nil, &m.bodyReads), m
}

func mountInvitations(t *testing.T, service *svc.ServiceContext, ready func(context.Context) bool, reads *atomic.Int32) *httptest.Server {
	t.Helper()
	cfg := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", MaxConcurrent: 2, MaxBytes: service.MaxBytes, TimeoutMillis: 2000}
	server, err := web.NewNoStore("invitations", cfg, ready)
	if err != nil {
		t.Fatal(err)
	}
	handler.RegisterHandlers(server.Routes, service)
	router, err := rest.NewServerless(server.Routes)
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = observedBody{r.Body, reads}
		router.Serve(w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

func request(t *testing.T, s *httptest.Server, method, path, body string) *http.Request {
	t.Helper()
	r, err := http.NewRequestWithContext(t.Context(), method, s.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Authorization", "Bearer admin")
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
	if err != nil {
		t.Fatal(err)
	}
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
	if status == 405 && !slices.Equal(h.Values("Allow"), []string{"GET"}) {
		t.Fatalf("allow: %v", h)
	}
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
		Title  string `json:"title"`
	}
	if r.Method == http.MethodHead {
		if len(body) != 0 {
			t.Fatalf("HEAD returned %s", body)
		}
	} else if json.Unmarshal(body, &problem, json.RejectUnknownMembers(true)) != nil || problem.Status != status || problem.Code != code || problem.Title != problemTitle(status, code) {
		t.Fatalf("got problem %s, want %d %s", body, status, code)
	}
	return reply{h, body, res.Close}
}

func problemTitle(status int, code string) string {
	switch code {
	case "dependency_unavailable":
		return "A dependency is unavailable"
	case "idempotency_in_progress":
		return "Retry the same request later"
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
	if err != nil || id == uuid.Nil || created.ID != id.String() || !slices.Equal(res.header.Values("Location"), []string{collection + "/" + created.ID}) {
		t.Fatalf("invalid creation: %v %s", res.header, res.body)
	}
	return created.ID
}

func TestInvitations(t *testing.T) {
	s, m := startServer(t)
	for _, path := range []string{"/livez", "/readyz"} {
		r := request(t, s, "GET", path, "")
		r.Header.Del("Authorization")
		send(t, s, r, 200, "")
	}
	id := create(t, s, post(t, s, payload))
	res := send(t, s, request(t, s, "GET", collection+"/"+id, ""), 200, "")
	var got types.Invitation
	if json.Unmarshal(res.body, &got, json.RejectUnknownMembers(true)) != nil || got != (types.Invitation{ID: id, Email: email}) {
		t.Fatalf("GET: %s", res.body)
	}
	m.expect(t, 1, 1, 1, 1)
}

func TestChecksBeforeBody(t *testing.T) {
	s, m := startServer(t)
	for _, tc := range []struct {
		method string
		auth   []string
		status int
		code   string
	}{
		{"POST", nil, 401, "unauthorized"},
		{"GET", nil, 401, "unauthorized"},
		{"POST", []string{"Bearer invalid"}, 401, "unauthorized"},
		{"POST", []string{"Bearer admin", "Bearer admin"}, 401, "unauthorized"},
		{"POST", []string{"Bearer reader"}, 403, "forbidden"},
		{"GET", []string{"Bearer writer"}, 403, "forbidden"},
		{"POST", []string{"Bearer unavailable"}, 503, "dependency_unavailable"},
		{"GET", []string{"Bearer unavailable"}, 503, "dependency_unavailable"},
	} {
		r := post(t, s, "{")
		if tc.method == "GET" {
			r = request(t, s, "GET", collection+"/bad", "")
		}
		r.Header["Authorization"] = tc.auth
		r.Header.Del("Idempotency-Key")
		if !send(t, s, r, tc.status, tc.code).closed && r.ContentLength != 0 {
			t.Fatal("kept the HTTP/1.1 connection open with an unread body")
		}
	}
	for _, keys := range [][]string{nil, {key, key}, {`"00000000-0000-0000-0000-000000000000"`}, {strings.Trim(key, `"`)}, {`"not-a-uuid"`}} {
		r := post(t, s, payload)
		r.Header["Idempotency-Key"] = keys
		if !send(t, s, r, 400, "invalid_request").closed {
			t.Fatal("kept the HTTP/1.1 connection open after key rejection")
		}
	}
	m.expect(t, 0, 0, 0, 0)
	if m.bodyReads.Load() != 0 {
		t.Fatal("read a protected body before access and key checks passed")
	}
	create(t, s, post(t, s, payload))
	m.expect(t, 1, 0, 1, 1)
	if m.bodyReads.Load() == 0 {
		t.Fatal("positive control did not observe a body read")
	}
}

func TestCreateInput(t *testing.T) {
	s, m := startServer(t)
	for _, body := range []string{
		`{`, `{}`, `{"email":""}`, `{"email":null}`, `{"email":42}`, `{"email":"invalid"}`,
		`{"email":"Alex <alex@example.test>"}`, `{"email":"alex@example.test,pat@example.test"}`,
		`{"email":"<alex@example.test>"}`, `{"email":" alex@example.test "}`,
		`{"email":"alex@example.test","email":"pat@example.test"}`,
		`{"email":"alex@example.test","tenant":"other"}`, `{"Email":"alex@example.test"}`,
		payload + payload, `{"email":"` + "\xff" + `@example.test"}`,
	} {
		send(t, s, post(t, s, body), 400, "invalid_request")
	}
	for _, media := range [][]string{nil, {"text/plain"}, {"application/json", "application/json"}, {"application/json; charset=us-ascii"}} {
		r := post(t, s, payload)
		r.Header["Content-Type"] = media
		send(t, s, r, 415, "unsupported_media_type")
	}
	r := post(t, s, payload)
	r.Header.Set("Content-Encoding", "identity")
	send(t, s, r, 415, "unsupported_media_type")

	m.expect(t, 0, 0, 0, 0)
}

func TestInvitationBodyLimit(t *testing.T) {
	for _, tc := range []struct {
		configured int64
		accepted   int
	}{{512, 512}, {4096, 4096}, {8192, 4096}} {
		for _, chunked := range []bool{false, true} {
			t.Run(fmt.Sprintf("MaxBytes=%d/chunked=%t", tc.configured, chunked), func(t *testing.T) {
				s, m := startServerWithLimit(t, tc.configured)
				padded := func(size int) *http.Request {
					r := post(t, s, payload+strings.Repeat(" ", size-len(payload)))
					r.Header.Set("Content-Type", "application/json; charset=utf-8")
					if chunked {
						r.ContentLength = -1
					}
					return r
				}
				send(t, s, padded(tc.accepted+1), 413, "too_large")
				m.expect(t, 0, 0, 0, 0)
				create(t, s, padded(tc.accepted))
				m.expect(t, 1, 0, 1, 1)
			})
		}
	}
}

func TestReadInputAndRouting(t *testing.T) {
	s, m := startServer(t)
	path := collection + "/" + missingID
	for _, id := range []string{"bad", "00000000-0000-0000-0000-000000000000", strings.ToUpper(missingID), strings.ReplaceAll(missingID, "-", ""), missingID + "?tenant=other"} {
		send(t, s, request(t, s, "GET", collection+"/"+id, ""), 400, "invalid_request")
	}
	r := request(t, s, "GET", path, "")
	r.Header.Set("Idempotency-Key", key)
	send(t, s, r, 400, "invalid_request")
	send(t, s, request(t, s, "GET", path, "{}"), 400, "invalid_request")
	for _, body := range []string{"{}", ""} {
		r := request(t, s, "GET", path, body)
		r.TransferEncoding = []string{"chunked"}
		r.ContentLength = -1
		send(t, s, r, 400, "invalid_request")
	}
	send(t, s, request(t, s, "DELETE", path, ""), 405, "method_not_allowed")
	send(t, s, request(t, s, "HEAD", path, ""), 405, "")
	send(t, s, request(t, s, "GET", path+"/extra", ""), 404, "not_found")
	m.expect(t, 0, 0, 0, 0)
	send(t, s, request(t, s, "GET", path, ""), 404, "not_found")
	m.expect(t, 0, 1, 0, 0)
}

func TestQuotaFailureIsNotAnAccessSourceFailure(t *testing.T) {
	s, m := startServer(t)
	logs := logtest.NewCollector(t)
	defer s.Close()
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{svc.ErrDependencyUnavailable, 503, "dependency_unavailable"},
		{svc.ErrDependencyTimeout, 504, "timeout"},
	} {
		m.mu.Lock()
		m.checkQuota = func(context.Context) error { return tc.err }
		m.mu.Unlock()
		send(t, s, post(t, s, payload), tc.status, tc.code)
	}
	s.Close()
	if strings.Count(logs.String(), "http request") != 2 || strings.Contains(logs.String(), "source_") {
		t.Fatal("quota problems must remain distinct from unavailable permissions")
	}
}

func TestOperationErrors(t *testing.T) {
	s, m := startServer(t)
	for i, tc := range []struct {
		dependency, commit error
		status             int
		code               string
	}{
		{svc.ErrDependencyUnavailable, nil, 503, "dependency_unavailable"},
		{svc.ErrInvalidReply, nil, 502, "invalid_reply"},
		{errors.Join(svc.ErrDependencyTimeout, context.DeadlineExceeded), nil, 504, "timeout"},
		{context.DeadlineExceeded, nil, 500, "internal"},
		{context.Canceled, nil, 500, "internal"},
		{nil, postgres.ErrCommitAborted, 500, "internal"},
		{nil, errors.Join(postgres.ErrCommitAborted, context.DeadlineExceeded), 500, "internal"},
		{nil, errors.Join(postgres.ErrCommitUnknown, context.DeadlineExceeded, svc.ErrDependencyTimeout), 500, "outcome_unknown"},
		{nil, idempotency.ErrUnresolved, 500, "outcome_unknown"},
	} {
		m.mu.Lock()
		m.checkQuota = func(context.Context) error { return tc.dependency }
		m.commitErr = tc.commit
		m.mu.Unlock()
		send(t, s, post(t, s, payload), tc.status, tc.code)
		m.expect(t, i+1, 0, i+1, 0)
	}
}

func (res reply) hides(t *testing.T, id string) {
	t.Helper()
	wire := fmt.Sprint(res.header) + string(res.body)
	if strings.Contains(wire, id) || strings.Contains(wire, email) {
		t.Fatalf("disclosed invitation: %s", wire)
	}
}

func TestRecoverWithoutResponseBody(t *testing.T) {
	s, m := startServer(t)
	logs := logtest.NewCollector(t)
	first, err := s.Client().Do(post(t, s, payload))
	if err != nil {
		t.Fatal(err)
	}
	first.Body.Close()
	m.expect(t, 1, 0, 1, 1)
	m.mu.Lock()
	m.checkQuota = func(context.Context) error { return svc.ErrDependencyUnavailable }
	m.mu.Unlock()

	retry := post(t, s, " "+payload)
	retry.Header.Set("Authorization", "Bearer refreshed")
	id := create(t, s, retry)
	if first.StatusCode != http.StatusCreated || first.Header.Get("Location") != collection+"/"+id {
		t.Fatalf("first reply %d %v, recovered %s", first.StatusCode, first.Header, id)
	}
	send(t, s, post(t, s, `{"email":"new@example.test"}`), 422, "idempotency_payload_mismatch").hides(t, id)
	m.expect(t, 3, 0, 1, 1)
	wantRef := idempotency.Scope{
		TenantID: "one", PrincipalID: "alex",
		Operation: string(svc.CreateInvitation), Key: strings.Trim(key, `"`),
	}.Ref()
	var outcomes []string
	for line := range strings.Lines(logs.String()) {
		var event struct {
			Content   string `json:"content"`
			OpRef     string `json:"op_ref"`
			OpOutcome string `json:"op_outcome"`
		}
		if json.Unmarshal([]byte(line), &event) == nil && event.Content == "http request" {
			if event.OpRef != wantRef {
				t.Fatalf("op_ref = %q, want %q", event.OpRef, wantRef)
			}
			outcomes = append(outcomes, event.OpOutcome)
		}
	}
	if !slices.Equal(outcomes, []string{"created", "replayed", "mismatch"}) {
		t.Fatalf("op_outcomes = %v, want [created replayed mismatch]", outcomes)
	}
}

func TestCurrentAccessAndScope(t *testing.T) {
	s, m := startServer(t)
	send(t, s, post(t, s, `{"email":"alex@outside.test"}`), 403, "forbidden")
	m.expect(t, 0, 0, 0, 0)
	if m.bodyReads.Load() == 0 {
		t.Fatal("expected the recipient check after reading the request")
	}
	id := create(t, s, post(t, s, payload))
	path := collection + "/" + id
	for _, token := range []string{"Bearer colleague", "Bearer another-tenant"} {
		read := request(t, s, "GET", path, "")
		read.Header.Set("Authorization", token)
		send(t, s, read, 404, "not_found").hides(t, id)
		write := post(t, s, payload)
		write.Header.Set("Authorization", token)
		if create(t, s, write) == id {
			t.Fatal("returned another scope's result")
		}
	}
	m.expect(t, 3, 2, 3, 3)

	m.mu.Lock()
	m.revoked = id
	m.mu.Unlock()
	send(t, s, request(t, s, "GET", path, ""), 404, "not_found").hides(t, id)
	send(t, s, post(t, s, payload), 403, "forbidden").hides(t, id)
	m.expect(t, 4, 3, 3, 3)
}

func TestInProgressAndOverload(t *testing.T) {
	s, m := startServer(t)
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	m.mu.Lock()
	m.checkQuota = func(ctx context.Context) error {
		entered <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	m.mu.Unlock()
	done := make(chan int, 2)
	start := func(r *http.Request) {
		t.Helper()
		go func() {
			res, err := s.Client().Do(r)
			if err != nil {
				done <- 0
				return
			}
			res.Body.Close()
			done <- res.StatusCode
		}()
		select {
		case <-entered:
		case status := <-done:
			t.Fatalf("expected a pending quota check, got status %d", status)
		}
	}
	start(post(t, s, payload))
	send(t, s, post(t, s, payload), 409, "idempotency_in_progress")
	send(t, s, post(t, s, `{"email":"new@example.test"}`), 422, "idempotency_payload_mismatch")
	other := post(t, s, payload)
	other.Header.Set("Idempotency-Key", `"30000000-0000-4000-8000-000000000002"`)
	start(other)
	send(t, s, post(t, s, payload), 503, "unavailable")
	m.expect(t, 4, 0, 2, 0)
	close(release)
	for range 2 {
		if status := <-done; status != 201 {
			t.Fatalf("after release got %d", status)
		}
	}
	m.expect(t, 4, 0, 2, 2)
}
