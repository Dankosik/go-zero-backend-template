package handler_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"uuid"

	"example.com/backend/examples/invitations/internal/api"
	"example.com/backend/examples/invitations/internal/handler"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

const (
	collection = "/v1/invitations"
	key        = `"30000000-0000-4000-8000-000000000001"`
	email      = "alex@example.test"
	payload    = `{"email":"alex@example.test"}`
	missingID  = "2155b307-ffc6-4d60-90e6-dfc62701be85"
)

type actorKey struct{}

func authenticate(next http.Handler) http.Handler {
	actors := map[string]svc.Actor{
		"Bearer admin":       {TenantID: "one", PrincipalID: "alex"},
		"Bearer reader":      {TenantID: "one", PrincipalID: "reader"},
		"Bearer writer":      {TenantID: "one", PrincipalID: "writer"},
		"Bearer unavailable": {TenantID: "one", PrincipalID: "unavailable"},
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		who, ok := actors[r.Header.Get("Authorization")]
		if !ok || len(r.Header.Values("Authorization")) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			web.Problem(w, http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), actorKey{}, who)))
	})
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

type stub struct {
	createFn  func(context.Context, svc.Actor, string, string) (api.Created, idempotency.Outcome, error)
	getFn     func(context.Context, svc.Actor, string) (api.Invitation, error)
	creates   atomic.Int32
	gets      atomic.Int32
	bodyReads atomic.Int32
}

func (s *stub) create(ctx context.Context, who svc.Actor, k, addr string) (api.Created, idempotency.Outcome, error) {
	s.creates.Add(1)
	return s.createFn(ctx, who, k, addr)
}

func (s *stub) get(ctx context.Context, who svc.Actor, id string) (api.Invitation, error) {
	s.gets.Add(1)
	return s.getFn(ctx, who, id)
}

func (s *stub) expect(t *testing.T, creates, gets int32) {
	t.Helper()
	if gotC, gotG := s.creates.Load(), s.gets.Load(); gotC != creates || gotG != gets {
		t.Fatalf("creates, gets = %d %d, want %d %d", gotC, gotG, creates, gets)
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

func startServer(t *testing.T) (*httptest.Server, *stub) {
	t.Helper()
	return startServerWithLimit(t, 4096)
}

func startServerWithLimit(t *testing.T, maxBytes int64) (*httptest.Server, *stub) {
	t.Helper()
	st := &stub{
		createFn: func(_ context.Context, _ svc.Actor, _, _ string) (api.Created, idempotency.Outcome, error) {
			return api.Created{ID: uuid.New().String()}, idempotency.OutcomeCreated, nil
		},
		getFn: func(_ context.Context, _ svc.Actor, _ string) (api.Invitation, error) {
			return api.Invitation{}, svc.ErrNotFound
		},
	}
	service := &svc.ServiceContext{
		MaxBytes:  maxBytes,
		Auth:      authenticate,
		Authorize: authorize,
		Create:    st.create,
		Get:       st.get,
	}
	cfg := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", MaxConcurrent: 2, MaxBytes: service.MaxBytes, TimeoutMillis: 2000}
	mux := http.NewServeMux()
	handler.Mount(mux, service)
	server, err := web.New(cfg.Server(), mux, web.WithNoStore())
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = observedBody{r.Body, &st.bodyReads}
		server.ServeHTTP(w, r)
	}))
	_ = s.Client()
	return s, st
}

func request(t *testing.T, s *httptest.Server, method, path, body string) *http.Request {
	t.Helper()
	r, err := http.NewRequestWithContext(t.Context(), method, s.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Authorization", "Bearer admin")
	if method == http.MethodPost {
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", key)
	}
	return r
}

func post(t *testing.T, s *httptest.Server, body string) *http.Request {
	t.Helper()
	return request(t, s, http.MethodPost, collection, body)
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
	for _, private := range []string{email, "alex@outside.test", strings.Trim(key, `"`), "app.invitations", "app.team_members", "action_denied", "resource_denied", "replay_denied", "source_unavailable", "source_timeout", "missing_caller"} {
		if strings.Contains(wire, private) {
			t.Fatal("private invitation data in the public problem")
		}
	}
	target := strings.TrimPrefix(r.URL.Path, collection+"/")
	if _, err := uuid.Parse(target); err == nil && strings.Contains(wire, target) {
		t.Fatal("echoed the requested invitation ID")
	}
	if status == http.StatusUnauthorized && h.Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("challenge: %v", h)
	}
	if status == http.StatusMethodNotAllowed && !slices.Equal(h.Values("Allow"), []string{"GET, HEAD"}) {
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
	res := send(t, s, r, http.StatusCreated, "")
	var created api.Created
	if err := json.Unmarshal(res.body, &created, json.RejectUnknownMembers(true)); err != nil {
		t.Fatal(err)
	}
	id, err := uuid.Parse(created.ID)
	if err != nil || id == uuid.Nil() || created.ID != id.String() || !slices.Equal(res.header.Values("Location"), []string{collection + "/" + created.ID}) {
		t.Fatalf("invalid creation: %v %s", res.header, res.body)
	}
	return created.ID
}

func TestInvitations(t *testing.T) {
	s, st := startServer(t)
	createdID := uuid.New().String()
	st.createFn = func(_ context.Context, _ svc.Actor, _, _ string) (api.Created, idempotency.Outcome, error) {
		return api.Created{ID: createdID}, idempotency.OutcomeCreated, nil
	}
	st.getFn = func(_ context.Context, _ svc.Actor, id string) (api.Invitation, error) {
		if id != createdID {
			return api.Invitation{}, svc.ErrNotFound
		}
		return api.Invitation{ID: id, Email: email}, nil
	}
	for _, path := range []string{"/livez", "/readyz"} {
		r := request(t, s, http.MethodGet, path, "")
		r.Header.Del("Authorization")
		send(t, s, r, http.StatusOK, "")
	}
	id := create(t, s, post(t, s, payload))
	res := send(t, s, request(t, s, http.MethodGet, collection+"/"+id, ""), http.StatusOK, "")
	var got api.Invitation
	if json.Unmarshal(res.body, &got, json.RejectUnknownMembers(true)) != nil || got != (api.Invitation{ID: id, Email: email}) {
		t.Fatalf("GET: %s", res.body)
	}
	st.expect(t, 1, 1)
}

func TestChecksBeforeBody(t *testing.T) {
	s, st := startServer(t)
	for _, tc := range []struct {
		method string
		auth   []string
		status int
		code   string
	}{
		{http.MethodPost, nil, http.StatusUnauthorized, "unauthorized"},
		{http.MethodGet, nil, http.StatusUnauthorized, "unauthorized"},
		{http.MethodPost, []string{"Bearer invalid"}, http.StatusUnauthorized, "unauthorized"},
		{http.MethodPost, []string{"Bearer admin", "Bearer admin"}, http.StatusUnauthorized, "unauthorized"},
		{http.MethodPost, []string{"Bearer reader"}, http.StatusForbidden, "forbidden"},
		{http.MethodGet, []string{"Bearer writer"}, http.StatusForbidden, "forbidden"},
		{http.MethodPost, []string{"Bearer unavailable"}, http.StatusServiceUnavailable, "dependency_unavailable"},
		{http.MethodGet, []string{"Bearer unavailable"}, http.StatusServiceUnavailable, "dependency_unavailable"},
	} {
		r := post(t, s, "{")
		if tc.method == http.MethodGet {
			r = request(t, s, http.MethodGet, collection+"/bad", "")
		}
		r.Header["Authorization"] = tc.auth
		r.Header.Del("Idempotency-Key")
		if !send(t, s, r, tc.status, tc.code).closed && r.ContentLength != 0 {
			t.Fatal("kept the HTTP/1.1 connection open with an unread body")
		}
	}
	for _, keys := range [][]string{nil, {key, key}, {key + ", " + key}, {`"00000000-0000-0000-0000-000000000000"`}, {strings.Trim(key, `"`)}, {`"not-a-uuid"`}} {
		r := post(t, s, payload)
		r.Header["Idempotency-Key"] = keys
		if !send(t, s, r, http.StatusBadRequest, "invalid_request").closed {
			t.Fatal("kept the HTTP/1.1 connection open after key rejection")
		}
	}
	st.expect(t, 0, 0)
	if st.bodyReads.Load() != 0 {
		t.Fatal("read a protected body before access and key checks passed")
	}
	create(t, s, post(t, s, payload))
	st.expect(t, 1, 0)
	if st.bodyReads.Load() == 0 {
		t.Fatal("positive control did not observe a body read")
	}
}

func TestCreateInput(t *testing.T) {
	s, st := startServer(t)
	for _, body := range []string{
		`{`, `[]`, `{}`, `{"email":""}`, `{"email":null}`, `{"email":42}`, `{"email":"invalid"}`,
		`{"email":"Alex <alex@example.test>"}`, `{"email":"alex@example.test,pat@example.test"}`,
		`{"email":"<alex@example.test>"}`, `{"email":" alex@example.test "}`,
		`{"email":"alex@example.test","email":"pat@example.test"}`,
		`{"email":"alex@example.test","tenant":"other"}`, `{"Email":"alex@example.test"}`,
		payload + payload, `{"email":"` + "\xff" + `@example.test"}`,
	} {
		send(t, s, post(t, s, body), http.StatusBadRequest, "invalid_request")
	}
	for _, media := range [][]string{nil, {"text/plain"}, {"application/json", "application/json"}, {"application/json; charset=us-ascii"}} {
		r := post(t, s, payload)
		r.Header["Content-Type"] = media
		send(t, s, r, http.StatusUnsupportedMediaType, "unsupported_media_type")
	}
	r := post(t, s, payload)
	r.Header.Set("Content-Encoding", "identity")
	send(t, s, r, http.StatusUnsupportedMediaType, "unsupported_media_type")

	st.expect(t, 0, 0)
	st.createFn = func(_ context.Context, _ svc.Actor, _, _ string) (api.Created, idempotency.Outcome, error) {
		return api.Created{}, "", svc.ErrForbidden
	}
	send(t, s, post(t, s, `{"email":"alex@outside.test"}`), http.StatusForbidden, "forbidden")
	st.expect(t, 1, 0)
}

func TestInvitationBodyLimit(t *testing.T) {
	for _, tc := range []struct {
		configured int64
		accepted   int
	}{{512, 512}, {4096, 4096}, {8192, 4096}} {
		for _, chunked := range []bool{false, true} {
			t.Run(fmt.Sprintf("MaxBytes=%d/chunked=%t", tc.configured, chunked), func(t *testing.T) {
				s, st := startServerWithLimit(t, tc.configured)
				padded := func(size int) *http.Request {
					r := post(t, s, payload+strings.Repeat(" ", size-len(payload)))
					r.Header.Set("Content-Type", "application/json; charset=utf-8")
					if chunked {
						r.ContentLength = -1
					}
					return r
				}
				send(t, s, padded(tc.accepted+1), http.StatusRequestEntityTooLarge, "too_large")
				st.expect(t, 0, 0)
				create(t, s, padded(tc.accepted))
				st.expect(t, 1, 0)
			})
		}
	}
}

func TestInvitationBodyLimitCapturedOnMount(t *testing.T) {
	service := &svc.ServiceContext{
		MaxBytes:  int64(len(payload)),
		Auth:      authenticate,
		Authorize: authorize,
		Create: func(context.Context, svc.Actor, string, string) (api.Created, idempotency.Outcome, error) {
			return api.Created{ID: missingID}, idempotency.OutcomeCreated, nil
		},
	}
	mux := http.NewServeMux()
	handler.Mount(mux, service)
	service.MaxBytes++

	for _, tc := range []struct {
		body string
		want int
	}{{payload, http.StatusCreated}, {payload + " ", http.StatusRequestEntityTooLarge}} {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, collection, strings.NewReader(tc.body))
		r.Header.Set("Authorization", "Bearer admin")
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", key)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Fatalf("body size %d: got %d %s, want %d", len(tc.body), w.Code, w.Body, tc.want)
		}
	}
}

func TestReadInputAndRouting(t *testing.T) {
	s, st := startServer(t)
	path := collection + "/" + missingID
	for _, id := range []string{"bad", "00000000-0000-0000-0000-000000000000", strings.ToUpper(missingID), strings.ReplaceAll(missingID, "-", ""), missingID + "?tenant=other"} {
		send(t, s, request(t, s, http.MethodGet, collection+"/"+id, ""), http.StatusBadRequest, "invalid_request")
	}
	r := request(t, s, http.MethodGet, path, "")
	r.Header.Set("Idempotency-Key", key)
	send(t, s, r, http.StatusBadRequest, "invalid_request")
	send(t, s, request(t, s, http.MethodGet, path, "{}"), http.StatusBadRequest, "invalid_request")
	for _, body := range []string{"{}", ""} {
		r := request(t, s, http.MethodGet, path, body)
		r.TransferEncoding = []string{"chunked"}
		r.ContentLength = -1
		send(t, s, r, http.StatusBadRequest, "invalid_request")
	}
	send(t, s, request(t, s, http.MethodDelete, path, ""), http.StatusMethodNotAllowed, "method_not_allowed")
	send(t, s, request(t, s, http.MethodGet, path+"/extra", ""), http.StatusNotFound, "not_found")
	st.expect(t, 0, 0)

	send(t, s, request(t, s, http.MethodHead, path, ""), http.StatusNotFound, "")
	send(t, s, request(t, s, http.MethodGet, path, ""), http.StatusNotFound, "not_found")
	st.getFn = func(_ context.Context, _ svc.Actor, _ string) (api.Invitation, error) {
		return api.Invitation{}, svc.ErrForbidden
	}
	send(t, s, request(t, s, http.MethodGet, path, ""), http.StatusNotFound, "not_found")
	st.expect(t, 0, 3)
}

func TestOperationErrors(t *testing.T) {
	s, st := startServer(t)
	var logs syncLogBuffer
	prevLog := slog.Default()
	slog.SetDefault(local.NewLogger(&logs))
	t.Cleanup(func() { slog.SetDefault(prevLog) })
	defer s.Close()
	for i, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{svc.ErrDependencyUnavailable, http.StatusServiceUnavailable, "dependency_unavailable"},
		{svc.ErrInvalidReply, http.StatusBadGateway, "invalid_reply"},
		{errors.Join(svc.ErrDependencyTimeout, context.DeadlineExceeded), http.StatusGatewayTimeout, "timeout"},
		{context.DeadlineExceeded, http.StatusGatewayTimeout, "timeout"},
		{context.Canceled, http.StatusInternalServerError, "internal"},
		{web.StatusError(http.StatusBadRequest), http.StatusBadRequest, "invalid_request"},
		{errors.New("app.invitations scan failed"), http.StatusInternalServerError, "internal"},
		{postgres.ErrCommitAborted, http.StatusServiceUnavailable, "dependency_unavailable"},
		{errors.Join(postgres.ErrCommitAborted, context.DeadlineExceeded), http.StatusGatewayTimeout, "timeout"},
		{errors.Join(postgres.ErrCommitUnknown, context.DeadlineExceeded, svc.ErrDependencyTimeout, web.StatusError(http.StatusBadRequest)), http.StatusInternalServerError, "outcome_unknown"},
		{idempotency.ErrUnresolved, http.StatusInternalServerError, "outcome_unknown"},
		{idempotency.ErrInProgress, http.StatusConflict, "idempotency_in_progress"},
		{idempotency.ErrMismatch, http.StatusUnprocessableEntity, "idempotency_payload_mismatch"},
		{svc.ErrReplayDenied, http.StatusForbidden, "forbidden"},
		{svc.ErrMissingCaller, http.StatusInternalServerError, "internal"},
	} {
		st.createFn = func(_ context.Context, _ svc.Actor, _, _ string) (api.Created, idempotency.Outcome, error) {
			return api.Created{}, "", fmt.Errorf("app.invitations: %w", tc.err)
		}
		send(t, s, post(t, s, payload), tc.status, tc.code)
		st.expect(t, int32(i+1), 0)
	}
	s.Close()
	if strings.Contains(logs.String(), "source_") {
		t.Fatal("dependency problems without source sentinel must remain distinct from unavailable permissions")
	}
}

func TestParameterBindingErrorReturnsProblemJSON(t *testing.T) {
	s, st := startServer(t)
	createdID := uuid.New().String()
	st.createFn = func(_ context.Context, _ svc.Actor, _, _ string) (api.Created, idempotency.Outcome, error) {
		return api.Created{ID: createdID}, idempotency.OutcomeCreated, nil
	}
	st.getFn = func(_ context.Context, _ svc.Actor, id string) (api.Invitation, error) {
		return api.Invitation{ID: id, Email: email}, nil
	}

	checkProblem := func(t *testing.T, r *http.Request) {
		t.Helper()
		res := send(t, s, r, http.StatusBadRequest, "invalid_request")
		if ct := res.header.Get("Content-Type"); ct != "application/problem+json" || strings.HasPrefix(ct, "text/plain") {
			t.Fatalf("binding error content-type = %q, want application/problem+json", ct)
		}
		for _, leaked := range []string{"Invalid format", "Header parameter", "Expected one value", "parameter"} {
			if strings.Contains(string(res.body), leaked) {
				t.Fatalf("binding error leaked internal parser detail %q in %s", leaked, res.body)
			}
		}
	}

	t.Run("invalid_path_uuid", func(t *testing.T) {
		checkProblem(t, request(t, s, http.MethodGet, collection+"/not-a-uuid", ""))
	})
	t.Run("missing_idempotency_key", func(t *testing.T) {
		r := post(t, s, payload)
		r.Header.Del("Idempotency-Key")
		checkProblem(t, r)
	})
	t.Run("duplicate_idempotency_key", func(t *testing.T) {
		r := post(t, s, payload)
		r.Header["Idempotency-Key"] = []string{key, key}
		checkProblem(t, r)
	})
	st.expect(t, 0, 0)
	if st.bodyReads.Load() != 0 {
		t.Fatal("read request body after parameter binding error")
	}

	id := create(t, s, post(t, s, payload))
	send(t, s, request(t, s, http.MethodGet, collection+"/"+id, ""), http.StatusOK, "")
	st.expect(t, 1, 1)
}
