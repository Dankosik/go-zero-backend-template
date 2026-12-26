package identity_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	local "example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/oteltest"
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

func (b *syncLogBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

func captureLogs(t testing.TB) *syncLogBuffer {
	t.Helper()
	buf := &syncLogBuffer{}
	prev := slog.Default()
	slog.SetDefault(local.NewLogger(buf))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

type bearerIssuer struct {
	*bearertest.Issuer
}

func newBearerIssuer(t *testing.T) *bearerIssuer {
	t.Helper()
	return &bearerIssuer{Issuer: bearertest.NewIssuer(t)}
}

func (i *bearerIssuer) offline() {
	i.SetCertsHandler(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
}

func (i *bearerIssuer) claims(audience string) map[string]any {
	now := i.Clock.Load()
	return map[string]any{
		"iss": i.URL, "aud": audience, "client_id": "web", "azp": "web",
		"sub": "private-user", "sid": "private-session", "jti": "private-id", "scope": "read create",
		"iat": now - 60, "exp": now + 3600,
	}
}

func (i *bearerIssuer) signBearer(t *testing.T, claims map[string]any) string {
	t.Helper()
	return "Bearer " + i.Sign(t, claims)
}

type bearerAPI struct {
	server   *httptest.Server
	audience string
	calls    atomic.Int32
}

func mountBearer(t *testing.T, trust *identity.Trust, audience string) *bearerAPI {
	t.Helper()
	cfg := local.Config{
		Profile: "local", ListenOn: "127.0.0.1:8080",
		TimeoutMillis: 2000, MaxBytes: 256, MaxConcurrent: 1,
	}
	middleware, err := identity.Bearer(trust, identity.Profile{ClientID: "web", Audience: audience}, "create")
	if err != nil {
		t.Fatal(err)
	}
	api := &bearerAPI{audience: audience}
	operation := func(w http.ResponseWriter, r *http.Request) {
		api.calls.Add(1)
		caller, ok := identity.Caller(r.Context())
		if !ok || caller.Subject != "private-user" || caller.Issuer != trust.Issuer() || caller.ClientID != "web" || !caller.HasScope("create") {
			t.Error("operation did not receive the verified caller")
		}
		var input struct {
			Name string `json:"name"`
		}
		if web.Decode(w, r, cfg.MaxBytes, &input) {
			_, _ = io.WriteString(w, audience+" "+input.Name)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /items", operation)
	mux.HandleFunc("GET /new", operation)
	mux.HandleFunc("GET /readyz/details", operation)
	mux.HandleFunc("POST /livez", operation)
	server, err := web.New(cfg.Server(), middleware(mux), web.WithReady(func(ctx context.Context) bool {
		return trust.Ready(ctx) == nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	api.server = httptest.NewTestServer(t, server)
	api.server.Start()
	api.server.Client().CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return api
}

func checkBearerProblem(t *testing.T, resp *http.Response, want int, wantCode string) {
	t.Helper()
	defer resp.Body.Close()
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
		Title  string `json:"title"`
	}
	codes := map[int]string{
		400: "invalid_request", 401: "unauthorized", 403: "forbidden",
		404: "not_found", 405: "method_not_allowed", 503: "dependency_unavailable",
	}
	if wantCode == "" {
		wantCode = codes[want]
	}
	wantTitle := http.StatusText(want)
	if wantCode == "dependency_unavailable" {
		wantTitle = "A dependency is unavailable"
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil || json.Unmarshal(body, &problem) != nil || resp.StatusCode != want || problem.Status != want ||
		problem.Code != wantCode || problem.Title != wantTitle || resp.Header.Get("Content-Type") != "application/problem+json" {
		t.Fatalf("got %d %q %q, want problem %d %q %q", resp.StatusCode, problem.Code, problem.Title, want, wantCode, wantTitle)
	}
	if (resp.Header.Get("WWW-Authenticate") == "Bearer") != (want == 401) {
		t.Fatalf("unexpected challenge for status %d", want)
	}
	if want == 405 && resp.Header.Get("Allow") != "POST" {
		t.Fatal("router lost the supported method")
	}
}

const bearerBody = `{"name":"example"}`

func (api *bearerAPI) request(t *testing.T, want int, method, path, body string, headers http.Header) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, api.server.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	maps.Copy(req.Header, headers)
	req.Header.Set("X-User-Id", "spoofed")
	req.Header.Set("Content-Type", "application/json")
	before := api.calls.Load()
	resp, err := api.server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if want >= 400 {
		wantCode := ""
		if want == 503 && path == "/readyz" {
			wantCode = "unavailable"
		}
		checkBearerProblem(t, resp, want, wantCode)
		if want != 400 && api.calls.Load() != before {
			t.Fatal("rejected request reached the operation")
		}
		return
	}
	data, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != want || method == "POST" && string(data) != api.audience+" example" {
		t.Fatalf("unexpected %s response, status %d", path, resp.StatusCode)
	}
}

func (api *bearerAPI) post(t *testing.T, want int, auth ...string) {
	t.Helper()
	api.request(t, want, "POST", "/items", bearerBody, http.Header{"Authorization": auth})
}

func TestBearerRejectsInvalidCredentialsBeforeOperation(t *testing.T) {
	issuer := newBearerIssuer(t)
	api := mountBearer(t, issuer.Trust(t), "a")
	valid := issuer.signBearer(t, issuer.claims("a"))
	api.post(t, 200, valid)
	api.post(t, 401)
	api.post(t, 401, valid, valid)
	api.post(t, 401, valid+", "+valid)
	api.post(t, 401, "Bearer")
	api.post(t, 401, valid+" extra")
	api.post(t, 401, "Basic "+strings.TrimPrefix(valid, "Bearer "))
	api.request(t, 401, "POST", "/items", bearerBody, http.Header{"Authorization": {valid}, "Cookie": {"__Host-session=value"}})
	for _, path := range []string{"/new", "/readyz/details", "/%6civez", "/alias/../readyz"} {
		api.request(t, 401, "GET", path, "", nil)
	}
	api.request(t, 401, "POST", "/livez", "", nil)
	api.request(t, 401, "GET", "/missing", "", nil)
	api.request(t, 401, "GET", "/items", "", nil)
	api.request(t, 404, "GET", "/missing", "", http.Header{"Authorization": {valid}})
	api.request(t, 405, "GET", "/items", "", http.Header{"Authorization": {valid}})
	other := newBearerIssuer(t)
	api.post(t, 401, other.signBearer(t, issuer.claims("a")))
}

func TestBearerRequiresConfiguration(t *testing.T) {
	if _, ok := identity.Caller(t.Context()); ok {
		t.Fatal("missing caller treated as authenticated")
	}
	trust := bearertest.NewIssuer(t).Trust(t)
	profile := identity.Profile{ClientID: "web", Audience: "a"}
	for _, tc := range []struct {
		trust   *identity.Trust
		profile identity.Profile
		scope   string
	}{
		{nil, profile, "read"},
		{&identity.Trust{}, profile, "read"},
		{trust, identity.Profile{ClientID: "web"}, "read"},
		{trust, identity.Profile{Audience: "a"}, "read"},
		{trust, profile, ""},
		{trust, profile, "read create"},
	} {
		if mw, err := identity.Bearer(tc.trust, tc.profile, tc.scope); mw != nil || !errors.Is(err, identity.ErrConfig) {
			t.Fatalf("incomplete bearer configuration = (mw!=nil:%t, %v), want nil middleware and ErrConfig", mw != nil, err)
		}
	}
}

func (api *bearerAPI) withholdBody(t *testing.T, status int, authorization string) {
	t.Helper()
	for _, framing := range []string{"Content-Length: 2", "Transfer-Encoding: chunked"} {
		t.Run(fmt.Sprintf("%d_%s", status, framing), func(t *testing.T) {
			conn, err := net.DialTimeout("tcp", api.server.Listener.Addr().String(), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			before := api.calls.Load()
			request := "POST /items HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\n" + framing + "\r\nAuthorization: " + authorization + "\r\n\r\n"
			if _, err := io.WriteString(conn, request); err != nil {
				t.Fatal(err)
			}
			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			if err != nil {
				t.Fatal(err)
			}
			checkBearerProblem(t, resp, status, "")
			if !resp.Close || api.calls.Load() != before {
				t.Fatal("did not reject before body handling and close the connection")
			}
		})
	}
}

func (api *bearerAPI) checkKeepAlive503(t *testing.T, authorization string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", api.server.Listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	request := "GET /new HTTP/1.1\r\nHost: local\r\nAuthorization: " + authorization + "\r\n\r\n"
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	checkBearerProblem(t, resp, http.StatusServiceUnavailable, "dependency_unavailable")
	if resp.Close {
		t.Fatal("bodyless GET 503 forced Connection: close")
	}
}

func TestBearerTrustFailuresAndRecovery(t *testing.T) {
	issuer := newBearerIssuer(t)
	issuer.offline()
	api := mountBearer(t, issuer.Trust(t), "a")
	valid := issuer.signBearer(t, issuer.claims("a"))
	unrecognized := "Bearer " + issuer.SignWithKID(t, "missing", issuer.claims("a"))
	api.request(t, 200, "GET", "/livez", "", nil)
	api.request(t, 503, "GET", "/readyz", "", nil)
	api.post(t, 503, valid)
	issuer.PublishKeys(issuer.Key.Public)
	issuer.Clock.Add(60)
	api.request(t, 200, "GET", "/readyz", "", nil)
	api.post(t, 200, valid)
	api.post(t, 401, unrecognized)
	api.withholdBody(t, 401, unrecognized)
	limited := issuer.claims("a")
	limited["scope"] = "read recreate"
	api.withholdBody(t, 403, issuer.signBearer(t, limited))
	delete(limited, "scope")
	api.post(t, 403, issuer.signBearer(t, limited))
	issuer.offline()
	issuer.Clock.Add(60)
	api.post(t, 200, valid)
	api.post(t, 503, unrecognized)
	issuer.Clock.Add(60)
	api.withholdBody(t, 503, valid)
	api.checkKeepAlive503(t, valid)
	api.request(t, 503, "GET", "/readyz", "", nil)
	api.request(t, 200, "GET", "/livez", "", nil)
	issuer.PublishKeys(issuer.Key.Public)
	issuer.Clock.Add(60)
	api.post(t, 200, valid)
	api.request(t, 200, "GET", "/readyz", "", nil)
}

func TestBearerReadinessDuringSlowRefresh(t *testing.T) {
	issuer := newBearerIssuer(t)
	trust := issuer.Trust(t, func(c *identity.Config) {
		c.Timeout = time.Second
		c.MaxAge = time.Hour
	})
	api := mountBearer(t, trust, "a")
	api.request(t, 200, "GET", "/readyz", "", nil)

	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	issuer.SetCertsHandler(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
			w.WriteHeader(http.StatusServiceUnavailable)
		case <-r.Context().Done():
			t.Error("JWKS refresh ended before the probe returned")
		}
	})
	issuer.Clock.Add(61)
	api.request(t, 503, "GET", "/readyz", "", nil)
	unblock()
	if err := trust.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	api.request(t, 200, "GET", "/readyz", "", nil)
	api.post(t, 200, issuer.signBearer(t, issuer.claims("a")))
	if got := issuer.JWKSRequests.Load(); got != 2 {
		t.Fatalf("JWKS requests = %d, want warmup and one failed refresh", got)
	}
}

func TestBearerTelemetry(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	issuer := newBearerIssuer(t)
	trust := issuer.Trust(t)
	api := mountBearer(t, trust, "a")
	recorder := oteltest.RecordSpans(t)
	logs := captureLogs(t)
	var nilTrust *identity.Trust
	slog.Info("trust_check",
		slog.Any("trust", trust),
		slog.Any("nil_trust", nilTrust),
		slog.Any("source", identity.TrustSource{Issuer: issuer.URL, CAFile: "/private/ca.pem"}),
	)
	if !strings.Contains(logs.String(), `"trust":"[redacted]"`) ||
		!strings.Contains(logs.String(), `"nil_trust":"[redacted]"`) ||
		!strings.Contains(logs.String(), `"source":"[redacted]"`) ||
		strings.Contains(logs.String(), "/private/ca.pem") {
		t.Fatalf("unexpected Trust/TrustSource slog redaction: %s", logs.String())
	}
	valid := issuer.signBearer(t, issuer.claims("a"))
	expired, denied := issuer.claims("a"), issuer.claims("a")
	expired["exp"] = issuer.Clock.Load() - 31
	denied["scope"] = "read"
	for _, tc := range []struct {
		outcome string
		auth    []string
	}{
		{"missing", nil},
		{"ambiguous", []string{valid, valid}},
		{"invalid", []string{"Bearer private-token"}},
		{"expired", []string{issuer.signBearer(t, expired)}},
		{"insufficient_scope", []string{issuer.signBearer(t, denied)}},
		{"accepted", []string{valid}},
		{"source_unavailable", []string{valid}},
	} {
		if tc.outcome == "source_unavailable" {
			issuer.offline()
			issuer.Clock.Add(120)
		}
		logs.Reset()
		recorder.Reset()
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/items?private-query", strings.NewReader(`{"name":"private-body"}`))
		r.Header["Authorization"] = tc.auth
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Cookie", "other=private-cookie")
		w := httptest.NewRecorder()
		api.server.Config.Handler.ServeHTTP(w, r)
		spans := recorder.Ended()
		if len(spans) != 1 || len(spans[0].Events()) != 1 || !strings.Contains(logs.String(), `"outcome":"`+tc.outcome+`"`) {
			t.Fatalf("missing authentication telemetry for %s", tc.outcome)
		}
		route := "unmatched"
		if tc.outcome == "accepted" {
			route = "/items"
		}
		if !strings.Contains(logs.String(), `"route":"`+route+`"`) {
			t.Fatalf("expected route %q for %s", route, tc.outcome)
		}
		span := spans[0]
		event := span.Events()[0]
		if event.Name != "bearer authentication" || len(event.Attributes) != 1 || event.Attributes[0].Value.AsString() != tc.outcome {
			t.Fatalf("expected span event for %s", tc.outcome)
		}
		observed := fmt.Sprint(logs.String(), span.Name(), span.Attributes(), span.Events(), span.Status(), w.Header())
		if w.Code >= 400 {
			observed += w.Body.String()
		}
		if strings.Contains(observed, "private-") || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("unsafe authentication response or telemetry for %s", tc.outcome)
		}
		for _, header := range tc.auth {
			if strings.Contains(observed, strings.TrimPrefix(header, "Bearer ")) {
				t.Fatalf("credential exposed for %s", tc.outcome)
			}
		}
	}

	points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "auth_source_errors_total")
	if len(points) != 1 || points[0].Value != 1 {
		t.Fatalf("auth_source_errors_total points = %+v, want 1 source_unavailable", points)
	}
	if reason, ok := points[0].Attributes.Value("access.reason"); !ok || reason.AsString() != "source_unavailable" {
		t.Fatalf("auth_source_errors_total access.reason = (%v, %v), want source_unavailable", reason, ok)
	}

	logs.Reset()
	recorder.Reset()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	r := httptest.NewRequestWithContext(canceled, "POST", "/items", strings.NewReader(bearerBody))
	r.Header.Set("Authorization", valid)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	api.server.Config.Handler.ServeHTTP(w, r)
	if w.Code != http.StatusInternalServerError || strings.Contains(logs.String(), `"msg":"bearer authentication"`) {
		t.Fatalf("canceled request produced status %d and logs %s", w.Code, logs.String())
	}
}

func TestBearerExpiredRequest(t *testing.T) {
	issuer := newBearerIssuer(t)
	api := mountBearer(t, issuer.Trust(t), "a")
	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	r := httptest.NewRequestWithContext(expired, http.MethodPost, "/items", strings.NewReader(bearerBody))
	r.Header.Set("Authorization", issuer.signBearer(t, issuer.claims("a")))
	w := httptest.NewRecorder()
	api.server.Config.Handler.ServeHTTP(w, r)
	checkBearerProblem(t, w.Result(), http.StatusGatewayTimeout, "timeout")
	if api.calls.Load() != 0 {
		t.Fatal("expired request reached operation")
	}
}

func TestBearerDiscoveryUnavailableTelemetry(t *testing.T) {
	const outcome = "source_unavailable"
	const providerBody = "private-discovery-response"
	reader := oteltest.RecordMetrics(t)
	recorder := oteltest.RecordSpans(t)
	logs := captureLogs(t)
	issuer := newBearerIssuer(t)
	var discoveryRequests atomic.Int32
	issuer.SetDiscoveryHandler(func(w http.ResponseWriter, _ *http.Request) {
		discoveryRequests.Add(1)
		http.Error(w, providerBody, http.StatusServiceUnavailable)
	})
	api := mountBearer(t, issuer.Trust(t), "a")

	raw := issuer.Sign(t, issuer.claims("a"))
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/items?private-query", strings.NewReader(`{"name":"private-body"}`))
	r.Header.Set("Authorization", "Bearer "+raw)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	api.server.Config.Handler.ServeHTTP(w, r)
	checkBearerProblem(t, w.Result(), http.StatusServiceUnavailable, "dependency_unavailable")
	if discoveryRequests.Load() != 1 || issuer.JWKSRequests.Load() != 0 || api.calls.Load() != 0 {
		t.Fatalf("requests to discovery, JWKS and operation = %d, %d, %d, want 1, 0, 0", discoveryRequests.Load(), issuer.JWKSRequests.Load(), api.calls.Load())
	}

	gotLogs := logs.String()
	if !strings.Contains(gotLogs, `"msg":"bearer authentication"`) || !strings.Contains(gotLogs, `"outcome":"`+outcome+`"`) {
		t.Errorf("missing %s authentication log", outcome)
	}
	spans := recorder.Ended()
	if len(spans) != 1 || len(spans[0].Events()) != 1 {
		t.Fatal("expected one span with one authentication event")
	}
	span := spans[0]
	event := span.Events()[0]
	if event.Name != "bearer authentication" || len(event.Attributes) != 1 ||
		event.Attributes[0].Key != "outcome" || event.Attributes[0].Value.AsString() != outcome {
		t.Errorf("expected span event with outcome %s", outcome)
	}
	points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "auth_source_errors_total")
	if len(points) != 1 || points[0].Value != 1 {
		t.Fatalf("expected one auth source error with reason %s", outcome)
	}
	if reason, ok := points[0].Attributes.Value("access.reason"); !ok || reason.AsString() != outcome {
		t.Errorf("expected access.reason %s", outcome)
	}
	observed := fmt.Sprint(gotLogs, span.Name(), span.Attributes(), span.Events(), span.Status(), points, w.Header(), w.Body.String())
	if strings.Contains(observed, "private-") || strings.Contains(observed, raw) || strings.Contains(observed, issuer.URL) {
		t.Fatal("discovery outage exposed private data in response or telemetry")
	}
}

func TestRecordAuthSourceErrorIsolatesMeterProviders(t *testing.T) {
	for _, wantReason := range []identity.AuthSourceReason{identity.AuthSourceUnavailable, identity.AuthSourceTimeout} {
		t.Run(string(wantReason), func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)
			identity.RecordAuthSourceError(t.Context(), "invalid_reason")
			identity.RecordAuthSourceError(t.Context(), wantReason)
			points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "auth_source_errors_total")
			if len(points) != 1 || points[0].Value != 1 {
				t.Fatalf("points = %+v, want 1 point with value 1", points)
			}
			if got, ok := points[0].Attributes.Value("access.reason"); !ok || got.AsString() != string(wantReason) {
				t.Fatalf("access.reason = (%v, %v), want %s", got, ok, wantReason)
			}
		})
	}
}
