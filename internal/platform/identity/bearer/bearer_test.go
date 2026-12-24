package identity_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/zeromicro/go-zero/core/logx/logtest"
	"github.com/zeromicro/go-zero/rest"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

type bearerIssuer struct {
	*keySource
	key signingKey
}

func newBearerIssuer(t *testing.T) *bearerIssuer {
	t.Helper()
	issuer := &bearerIssuer{newKeySource(t), newSigningKey(t, "key")}
	issuer.publish(issuer.key.public)
	return issuer
}

func (i *bearerIssuer) offline() {
	i.handle(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
}

func (i *bearerIssuer) token(audience string) *jwt.Token {
	now := i.clock.Load()
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss": i.cfg.Issuer, "aud": audience, "client_id": "web", "azp": "web",
		"sub": "private-user", "sid": "private-session", "jti": "private-id", "scope": "read create",
		"iat": now - 60, "exp": now + 3600,
	})
	token.Header[jwt.HeaderKeyID] = i.key.public.KID
	token.Header[jwt.HeaderType] = "at+jwt"
	return token
}

func (i *bearerIssuer) sign(t *testing.T, token *jwt.Token) string {
	t.Helper()
	raw, err := token.SignedString(i.key.private)
	if err != nil {
		t.Fatal(err)
	}
	return "Bearer " + raw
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
	auth, err := identity.Bearer(trust, identity.Profile{ClientID: "web", Audience: audience}, "create")
	if err != nil {
		t.Fatal(err)
	}
	server, err := web.New(audience, cfg, auth.Ready)
	if err != nil {
		t.Fatal(err)
	}
	server.Routes.Use(auth.Middleware)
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
	server.Routes.AddRoutes([]rest.Route{
		{Method: "POST", Path: "/items", Handler: operation},
		{Method: "GET", Path: "/new", Handler: operation},
		{Method: "GET", Path: "/readyz/details", Handler: operation},
		{Method: "POST", Path: "/livez", Handler: operation},
	})
	router, err := rest.NewServerless(server.Routes)
	if err != nil {
		t.Fatal(err)
	}
	api.server = httptest.NewServer(http.HandlerFunc(router.Serve))
	t.Cleanup(api.server.Close)
	api.server.Client().CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return api
}

func checkBearerProblem(t *testing.T, resp *http.Response, want int, wantCode string) {
	t.Helper()
	defer resp.Body.Close()
	var problem struct {
		Status int
		Code   string
		Title  string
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

func TestBearerResourceAndIssuerIsolation(t *testing.T) {
	issuer := newBearerIssuer(t)
	trust := issuer.trust(t)
	a, b := mountBearer(t, trust, "a"), mountBearer(t, trust, "b")
	tokenA := issuer.sign(t, issuer.token("a"))
	tokenB := issuer.sign(t, issuer.token("b"))
	a.post(t, 200, tokenA)
	b.post(t, 200, tokenB)
	b.post(t, 401, tokenA)
	a.post(t, 401, tokenB)
	other := newKeySource(t)
	other.publish(issuer.key.public)
	otherAPI := mountBearer(t, other.trust(t), "a")
	otherAPI.post(t, 401, tokenA)
	otherToken := issuer.token("a")
	mapClaims(t, otherToken)["iss"] = other.cfg.Issuer
	otherAPI.post(t, 200, issuer.sign(t, otherToken))
	a.request(t, 400, "POST", "/items", "{", http.Header{"Authorization": {tokenA}})
}

func mapClaims(t *testing.T, tok *jwt.Token) jwt.MapClaims {
	t.Helper()
	claims, ok := tok.Claims.(jwt.MapClaims)
	if !ok {
		t.Fatalf("unexpected token claims type %T", tok.Claims)
	}
	return claims
}

func TestBearerRejectsInvalidCredentialsBeforeOperation(t *testing.T) {
	issuer := newBearerIssuer(t)
	api := mountBearer(t, issuer.trust(t), "a")
	valid := issuer.sign(t, issuer.token("a"))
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
	api.request(t, 404, "GET", "/missing", "", nil)
	api.request(t, 405, "GET", "/items", "", nil)
	for _, claim := range []string{"iss", "aud", "sub", "client_id", "iat", "exp", "jti"} {
		t.Run("missing_"+claim, func(t *testing.T) {
			token := issuer.token("a")
			delete(mapClaims(t, token), claim)
			api.post(t, 401, issuer.sign(t, token))
		})
	}
	for name, modify := range map[string]func(*testing.T, *jwt.Token){
		"id": func(t *testing.T, v *jwt.Token) {
			v.Header["typ"] = "JWT"
			mapClaims(t, v)["aud"] = "web"
		},
		"id_matching_audience": func(_ *testing.T, v *jwt.Token) { v.Header["typ"] = "JWT" },
		"missing_kid":          func(_ *testing.T, v *jwt.Token) { delete(v.Header, "kid") },
		"unsupported_algorithm": func(_ *testing.T, v *jwt.Token) {
			v.Header["alg"] = "RS512"
			v.Method = jwt.SigningMethodRS512
		},
		"jku":            func(_ *testing.T, v *jwt.Token) { v.Header["jku"] = issuer.cfg.Issuer },
		"x5u":            func(_ *testing.T, v *jwt.Token) { v.Header["x5u"] = issuer.cfg.Issuer },
		"expired":        func(t *testing.T, v *jwt.Token) { mapClaims(t, v)["exp"] = issuer.clock.Load() - 1 },
		"future":         func(t *testing.T, v *jwt.Token) { mapClaims(t, v)["nbf"] = issuer.clock.Load() + 60 },
		"extra_audience": func(t *testing.T, v *jwt.Token) { mapClaims(t, v)["aud"] = []string{"a", "b"} },
	} {
		t.Run(name, func(t *testing.T) {
			token := issuer.token("a")
			modify(t, token)
			api.post(t, 401, issuer.sign(t, token))
		})
	}
	other := newBearerIssuer(t)
	api.post(t, 401, other.sign(t, issuer.token("a")))
}

func TestBearerRequiresConfiguration(t *testing.T) {
	if _, ok := identity.Caller(t.Context()); ok {
		t.Fatal("missing caller treated as authenticated")
	}
	trust := newKeySource(t).trust(t)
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
		if auth, err := identity.Bearer(tc.trust, tc.profile, tc.scope); auth.Middleware != nil || auth.Ready != nil || !errors.Is(err, identity.ErrConfig) {
			t.Fatalf("incomplete bearer configuration = (%+v, %v), want zero auth and ErrConfig", auth, err)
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
	api := mountBearer(t, issuer.trust(t), "a")
	valid := issuer.sign(t, issuer.token("a"))
	unknown := issuer.token("a")
	unknown.Header["kid"] = "missing"
	unrecognized := issuer.sign(t, unknown)
	api.request(t, 200, "GET", "/livez", "", nil)
	api.request(t, 503, "GET", "/readyz", "", nil)
	api.post(t, 503, valid)
	issuer.publish(issuer.key.public)
	issuer.clock.Add(60)
	api.request(t, 200, "GET", "/readyz", "", nil)
	api.post(t, 200, valid)
	api.post(t, 401, unrecognized)
	api.withholdBody(t, 401, unrecognized)
	limited := issuer.token("a")
	mapClaims(t, limited)["scope"] = "read recreate"
	api.withholdBody(t, 403, issuer.sign(t, limited))
	delete(mapClaims(t, limited), "scope")
	api.post(t, 403, issuer.sign(t, limited))
	issuer.offline()
	issuer.clock.Add(60)
	api.post(t, 200, valid)
	api.post(t, 503, unrecognized)
	issuer.clock.Add(60)
	api.withholdBody(t, 503, valid)
	api.checkKeepAlive503(t, valid)
	api.request(t, 503, "GET", "/readyz", "", nil)
	api.request(t, 200, "GET", "/livez", "", nil)
	issuer.publish(issuer.key.public)
	issuer.clock.Add(60)
	api.post(t, 200, valid)
	api.request(t, 200, "GET", "/readyz", "", nil)
}

func TestBearerReadinessDuringSlowRefresh(t *testing.T) {
	issuer := newBearerIssuer(t)
	issuer.cfg.Timeout = time.Second
	issuer.cfg.MaxAge = time.Hour
	trust := issuer.trust(t)
	api := mountBearer(t, trust, "a")
	api.request(t, 200, "GET", "/readyz", "", nil)

	release := make(chan struct{})
	issuer.handle(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
			w.WriteHeader(http.StatusServiceUnavailable)
		case <-r.Context().Done():
			t.Error("JWKS refresh ended before the probe returned")
		}
	})
	issuer.clock.Add(61)
	api.request(t, 503, "GET", "/readyz", "", nil)
	close(release)
	if err := trust.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	api.request(t, 200, "GET", "/readyz", "", nil)
	api.post(t, 200, issuer.sign(t, issuer.token("a")))
	if got := issuer.requests.Load(); got != 2 {
		t.Fatalf("JWKS requests = %d, want warmup and one failed refresh", got)
	}
}

func TestBearerTelemetry(t *testing.T) {
	issuer := newBearerIssuer(t)
	api := mountBearer(t, issuer.trust(t), "a")
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer func() {
		if err := provider.Shutdown(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	defer otel.SetTracerProvider(otel.GetTracerProvider())
	otel.SetTracerProvider(provider)
	logs := logtest.NewCollector(t)
	valid := issuer.sign(t, issuer.token("a"))
	expired, denied := issuer.token("a"), issuer.token("a")
	mapClaims(t, expired)["exp"] = issuer.clock.Load() - 1
	mapClaims(t, denied)["scope"] = "read"
	for _, tc := range []struct {
		outcome string
		auth    []string
	}{
		{"missing", nil},
		{"ambiguous", []string{valid, valid}},
		{"invalid", []string{"Bearer private-token"}},
		{"expired", []string{issuer.sign(t, expired)}},
		{"insufficient_scope", []string{issuer.sign(t, denied)}},
		{"accepted", []string{valid}},
		{"jwks_unavailable", []string{valid}},
	} {
		if tc.outcome == "jwks_unavailable" {
			issuer.offline()
			issuer.clock.Add(120)
		}
		logs.Reset()
		recorder.Reset()
		r := httptest.NewRequest(http.MethodPost, "/items?private-query", strings.NewReader(`{"name":"private-body"}`))
		r.Header["Authorization"] = tc.auth
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Cookie", "other=private-cookie")
		w := httptest.NewRecorder()
		api.server.Config.Handler.ServeHTTP(w, r)
		spans := recorder.Ended()
		if len(spans) != 1 || len(spans[0].Events()) != 1 || !strings.Contains(logs.String(), `"outcome":"`+tc.outcome+`"`) {
			t.Fatalf("missing authentication telemetry for %s", tc.outcome)
		}
		switch tc.outcome {
		case "insufficient_scope":
			if !strings.Contains(logs.String(), `"caller_kind":"user"`) || !strings.Contains(logs.String(), `"access_reason":"action_denied"`) {
				t.Fatalf("missing access decision for %s: %s", tc.outcome, logs.String())
			}
		case "jwks_unavailable":
			if !strings.Contains(logs.String(), `"caller_kind":"unknown"`) || !strings.Contains(logs.String(), `"access_reason":"source_unavailable"`) {
				t.Fatalf("missing access decision for %s: %s", tc.outcome, logs.String())
			}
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

	logs.Reset()
	recorder.Reset()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	r := httptest.NewRequestWithContext(canceled, "POST", "/items", strings.NewReader(bearerBody))
	r.Header.Set("Authorization", valid)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	api.server.Config.Handler.ServeHTTP(w, r)
	if w.Code != http.StatusInternalServerError || strings.Contains(logs.String(), `"outcome":"jwks_unavailable"`) {
		t.Fatalf("canceled request produced status %d and logs %s", w.Code, logs.String())
	}
}
