package contract_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/pathvar"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/probe"
)

func testAuth(ready func(context.Context) bool, authenticate func(*http.Request) (*http.Request, error)) web.Auth {
	var mw rest.Middleware
	if authenticate != nil {
		mw = func(next http.HandlerFunc) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				authenticated, err := authenticate(r)
				switch {
				case errors.Is(err, web.ErrTrust):
					web.Problem(w, http.StatusServiceUnavailable)
				case err != nil:
					web.Problem(w, http.StatusInternalServerError)
				case authenticated == nil:
					w.Header().Set("WWW-Authenticate", "Bearer")
					web.Problem(w, http.StatusUnauthorized)
				default:
					next(w, authenticated)
				}
			}
		}
	}
	return web.Auth{Ready: ready, Middleware: mw}
}

func protectedSettings(t *testing.T) (local.Server, web.TLS) {
	t.Helper()
	dir := t.TempDir()
	if err := mtls.Write(dir); err != nil {
		t.Fatal(err)
	}
	c := local.Server{ListenOn: address(t), TimeoutMillis: 1000, ShutdownWaitMillis: 4550, MaxConcurrent: 1, MaxBytes: 256}
	return c, web.TLS{CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"}
}

func TestProtectedRoutes(t *testing.T) {
	c, files := protectedSettings(t)
	usable := false
	probes := 0
	var verificationError error
	auth := testAuth(
		func(context.Context) bool {
			probes++
			return usable
		},
		func(r *http.Request) (*http.Request, error) {
			if verificationError != nil {
				return r, verificationError
			}
			if !usable {
				return nil, web.ErrTrust
			}
			if r.Header.Get("Authorization") == "Bearer "+marker {
				return r.WithContext(context.WithValue(r.Context(), actorKey{}, "approved")), nil
			}
			return nil, nil
		},
	)
	for _, invalid := range []web.Auth{{}, {Ready: auth.Ready}, {Middleware: auth.Middleware}, auth} {
		if _, err := web.NewProtected(t.Context(), "protected", c, files, invalid, nil); !errors.Is(err, web.ErrTrust) {
			t.Fatal("missing verification did not block startup")
		}
	}
	usable = true
	s, err := web.NewProtected(t.Context(), "protected", c, files, auth, nil)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	handle := func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Context().Value(actorKey{}) != "approved" {
			t.Error("verified identity did not reach the handler")
		}
		w.WriteHeader(http.StatusNoContent)
	}
	s.Routes.AddRoute(rest.Route{Method: "GET", Path: "/read", Handler: handle})
	s.Routes.AddRoutes([]rest.Route{{Method: "POST", Path: "/new/:id", Handler: handle}, {Method: "POST", Path: "/livez", Handler: handle}})
	routes, err := rest.NewServerless(s.Routes)
	if err != nil {
		t.Fatal(err)
	}
	startupProbes := probes
	for _, tc := range []struct{ method, path string }{
		{"GET", "/read"}, {"POST", "/new/7"}, {"POST", "/livez"}, {"POST", "/readyz"},
	} {
		r := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, nil)
		w := httptest.NewRecorder()
		routes.Serve(w, r)
		if w.Code != 401 || w.Result().Header.Get("WWW-Authenticate") != "Bearer" || calls != 0 {
			t.Fatal("unprotected route", tc)
		}
	}
	r := httptest.NewRequestWithContext(t.Context(), "POST", "/new/7", nil)
	r.Header.Set("Authorization", "Bearer "+marker)
	w := httptest.NewRecorder()
	routes.Serve(w, r)
	if w.Code != 204 || calls != 1 {
		t.Fatal("approved caller did not reach new route")
	}
	for _, tc := range []struct {
		err    error
		status int
	}{
		{errors.Join(errors.New(marker), web.ErrTrust), 503},
		{errors.New(marker), 500},
	} {
		verificationError = tc.err
		w = httptest.NewRecorder()
		routes.Serve(w, r)
		if w.Code != tc.status || w.Result().Header.Get("WWW-Authenticate") != "" || strings.Contains(w.Body.String(), marker) || calls != 1 {
			t.Errorf("verification failure: got HTTP %d and %d handler calls, want HTTP %d and one prior call", w.Code, calls, tc.status)
		}
	}
	verificationError = nil
	usable = false
	w = httptest.NewRecorder()
	routes.Serve(w, r)
	if w.Code != 503 || calls != 1 {
		t.Fatal("request admitted without usable verification")
	}
	if probes != startupProbes {
		t.Error("business requests performed a separate readiness check")
	}
	w = httptest.NewRecorder()
	routes.Serve(w, httptest.NewRequest(http.MethodGet, "/readyz", http.NoBody))
	if w.Code != 503 || probes != startupProbes+1 {
		t.Error("readiness did not check current trust")
	}
}

type actorKey struct{}

func TestProtectedStartup(t *testing.T) {
	c, files := protectedSettings(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	auth := testAuth(
		func(got context.Context) bool {
			cancel()
			if got.Err() != context.Canceled {
				t.Error("verifier did not receive startup cancellation")
			}
			return false
		},
		func(r *http.Request) (*http.Request, error) { return r, nil },
	)
	if s, err := web.NewProtected(ctx, "canceled", c, files, auth, nil); s != nil || !errors.Is(err, context.Canceled) {
		t.Errorf("cancellation during verification returned %v", err)
	}
	auth.Ready = func(context.Context) bool { t.Error("called verifier after startup deadline"); return true }
	expired, stop := context.WithTimeout(t.Context(), 0)
	defer stop()
	if s, err := web.NewProtected(expired, "expired", c, files, auth, nil); s != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expired startup returned %v", err)
	}
	auth.Ready = func(context.Context) bool { return true }
	for _, offset := range []time.Duration{-2 * time.Hour, 2 * time.Hour} {
		dir := t.TempDir()
		if err := mtls.WriteServer(dir, "server.test", time.Now().Add(offset)); err != nil {
			t.Fatal(err)
		}
		invalid := web.TLS{CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"}
		if s, err := web.NewProtected(t.Context(), "invalid", c, invalid, auth, nil); s != nil || !errors.Is(err, web.ErrTrust) {
			t.Errorf("accepted server identity with time offset %v", offset)
		}
	}
	for _, invalid := range []local.Server{
		{ListenOn: c.ListenOn, TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 1, ShutdownWaitMillis: 4549},
		{ListenOn: c.ListenOn, TimeoutMillis: 5000, MaxBytes: 4096, MaxConcurrent: 1, ShutdownWaitMillis: 7049},
		{ListenOn: "127.0.0.1:0", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 1, ShutdownWaitMillis: 5000},
	} {
		if s, err := web.NewProtected(t.Context(), "invalid", invalid, files, auth, nil); s != nil || err == nil {
			t.Errorf("invalid HTTPS settings accepted: %+v", invalid)
		}
	}
}

func TestProtectedRoutingFailures(t *testing.T) {
	c, files := protectedSettings(t)
	checks := 0
	var verificationError error
	auth := testAuth(
		func(context.Context) bool { return true },
		func(r *http.Request) (*http.Request, error) {
			checks++
			if r.Header.Get("Authorization") == "Bearer panic" {
				panic(marker)
			}
			if _, ok := r.Context().Deadline(); !ok || !trace.SpanContextFromContext(r.Context()).IsValid() {
				t.Error("authentication lost the request deadline or server span")
			}
			if verificationError != nil {
				return nil, verificationError
			}
			if r.Header.Get("Authorization") == "Bearer "+marker {
				return r, nil
			}
			return nil, nil
		},
	)
	s, err := web.NewProtected(t.Context(), "protected", c, files, auth, nil)
	if err != nil {
		t.Fatal(err)
	}
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer func() {
		if err := provider.Shutdown(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	defer otel.SetTracerProvider(otel.GetTracerProvider())
	otel.SetTracerProvider(provider)
	var logs bytes.Buffer
	defer logx.SetWriter(logx.Reset())
	logx.SetWriter(logx.NewWriter(&logs))

	var routes *rest.Serverless
	requests := 0
	check := func(method, path string, authorized bool, status int, allow string) {
		t.Helper()
		requests++
		r := httptest.NewRequestWithContext(t.Context(), method, path, nil)
		if authorized {
			r.Header.Set("Authorization", "Bearer "+marker)
		}
		w := httptest.NewRecorder()
		routes.Serve(w, r)
		challenge := ""
		if status == http.StatusUnauthorized {
			challenge = "Bearer"
		}
		header := w.Result().Header
		if got := header.Values("Cache-Control"); !slices.Equal(got, []string{"no-store"}) {
			t.Errorf("%s %s: got HTTP %d Cache-Control=%q, want no-store", method, path, w.Code, got)
		}
		if w.Code != status || header.Get("Allow") != allow || header.Get("WWW-Authenticate") != challenge {
			t.Errorf("%s %s: got %d Allow=%q challenge=%q, want %d Allow=%q challenge=%q", method, path,
				w.Code, header.Get("Allow"), header.Get("WWW-Authenticate"), status, allow, challenge)
		}
	}
	entries := 0
	s.Routes.AddRoute(rest.Route{Method: "GET", Path: "/items/:id", Handler: func(w http.ResponseWriter, _ *http.Request) {
		entries++
		before := checks
		check("GET", "/missing", true, 503, "")
		check("POST", "/items/7", true, 503, "")
		check("GET", "/livez", false, 200, "")
		check("GET", "/readyz", false, 503, "")
		if checks != before {
			t.Error("saturated requests or liveness reached the verifier")
		}
		w.WriteHeader(http.StatusNoContent)
	}})
	routes, err = rest.NewServerless(s.Routes)
	if err != nil {
		t.Fatal(err)
	}
	check("GET", "/items/7", false, 401, "")
	if spans := recorder.Ended(); len(spans) != 1 || spans[0].Name() != "/items/:id" {
		t.Error("matched denial lost its route span")
	}
	check("GET", "/missing", false, 401, "")
	check("POST", "/items/7", false, 401, "")
	verificationError = web.ErrTrust
	check("GET", "/missing", true, 503, "")
	check("POST", "/items/7", true, 503, "")
	verificationError = errors.New(marker)
	check("POST", "/items/7", true, 500, "")
	verificationError = nil
	check("GET", "/missing", true, 404, "")
	check("POST", "/items/7", true, 405, "GET")
	check("GET", "/items/7", true, 204, "")
	if checks != 9 {
		t.Errorf("got %d verifications for nine admitted requests", checks)
	}
	for _, method := range []string{"GET", "POST"} {
		requests++
		start, spanStart := logs.Len(), len(recorder.Ended())
		panicRequest := httptest.NewRequestWithContext(t.Context(), method, "/items/7", nil)
		panicRequest.Header.Set("Authorization", "Bearer panic")
		reply := httptest.NewRecorder()
		routes.Serve(reply, panicRequest)
		if entries != 1 || reply.Code != 500 || reply.Result().Header.Get("Allow") != "" || reply.Result().Header.Get("Traceparent") == "" ||
			!strings.Contains(reply.Body.String(), `"code":"internal"`) ||
			strings.Contains(reply.Body.String(), marker) || strings.Contains(logs.String(), marker) {
			t.Fatalf("unexpected verifier panic response: %d header=%v", reply.Code, reply.Result().Header)
		}
		var event struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
			Span   string `json:"span"`
			Panic  bool   `json:"panic"`
		}
		spans := recorder.Ended()[spanStart:]
		if json.Unmarshal(logs.Bytes()[start:], &event) != nil || event.Status != 500 || event.Code != "internal" || !event.Panic || len(spans) != 1 || event.Span != spans[0].SpanContext().SpanID().String() {
			t.Fatalf("missing or inconsistent panic completion for %s", method)
		}
	}
	check("GET", "/missing", true, 404, "")
	spans := recorder.Ended()
	if len(spans) != requests || strings.Count(logs.String(), "http request") != requests {
		t.Errorf("expected exactly one span and completion per request for %d requests", requests)
	}
	for _, span := range spans {
		if strings.Count(logs.String(), span.SpanContext().SpanID().String()) != 1 {
			t.Errorf("expected one completion for %q", span.Name())
		}
	}
}

func TestTermBeforeServing(t *testing.T) {
	if os.Getenv("TEST_TERM_BEFORE_SERVING") == "" {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestTermBeforeServing$")
		cmd.Env = append(os.Environ(), "TEST_TERM_BEFORE_SERVING=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("startup stuck or failed: %v %s", err, out)
		}
		return
	}
	c, files := protectedSettings(t)
	ctx, cancel := local.Startup(3 * time.Second)
	defer cancel()
	auth := testAuth(func(context.Context) bool { return true }, func(r *http.Request) (*http.Request, error) { return r, nil })
	s, err := web.NewProtected(ctx, "stopping", c, files, auth, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Routes.Stop()
	stopped := make(chan struct{})
	proc.AddShutdownListener(func() { close(stopped) })
	interrupted := false
	s.Routes.Use(func(next http.HandlerFunc) http.HandlerFunc {
		if !interrupted {
			interrupted = true
			if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			<-stopped
		}
		return next
	})
	if err := s.Serve(ctx); !errors.Is(err, context.Canceled) || !interrupted {
		t.Fatal("listener started after shutdown", err)
	}
}

func runProtectedDrainChild(t *testing.T) {
	t.Helper()
	dir := os.Getenv("TEST_PROTECTED_DIR")
	listenOn := os.Getenv("TEST_PROTECTED_LISTEN")
	issuerURL := os.Getenv("TEST_PROTECTED_ISSUER")
	caPEM, err := os.ReadFile(filepath.Join(dir, "oidc-ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("invalid oidc ca")
	}
	trust, err := identity.NewTrust(identity.Config{
		Issuer: issuerURL, Roots: roots,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second, MaxBytes: 64 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer trust.Close()

	auth, err := identity.Bearer(trust, identity.Profile{ClientID: "web-client", Audience: "protected-api"}, "items.read")
	if err != nil {
		t.Fatal(err)
	}
	srvCfg := local.Server{
		ListenOn: listenOn, TimeoutMillis: 1500, ShutdownWaitMillis: 5000, MaxConcurrent: 1, MaxBytes: 256,
	}
	files := web.TLS{CertFile: filepath.Join(dir, "server.pem"), KeyFile: filepath.Join(dir, "server.key")}
	startup, cancel := local.Startup(3 * time.Second)
	defer cancel()
	s, err := web.NewProtected(startup, "protected-drain", srvCfg, files, auth, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Routes.Stop()

	enteredFile := filepath.Join(dir, "entered")
	releaseFile := filepath.Join(dir, "release")
	canceledFile := filepath.Join(dir, "canceled")
	var writes atomic.Int32
	s.Routes.AddRoutes([]rest.Route{
		{Method: http.MethodGet, Path: "/v1/items/:id", Handler: func(w http.ResponseWriter, r *http.Request) {
			caller, ok := identity.Caller(r.Context())
			if !ok {
				web.Problem(w, http.StatusInternalServerError)
				return
			}
			web.JSON(w, http.StatusOK, map[string]string{"id": pathvar.Vars(r)["id"], "sub": caller.Subject}, "")
		}},
		{Method: http.MethodPost, Path: "/v1/items", Handler: func(w http.ResponseWriter, r *http.Request) {
			caller, ok := identity.Caller(r.Context())
			if !ok || !caller.HasScope("items.write") {
				web.Problem(w, http.StatusForbidden)
				return
			}
			var body struct {
				Name string `json:"name"`
			}
			if !web.Decode(w, r, srvCfg.MaxBytes, &body) {
				return
			}
			if body.Name == "" {
				web.Problem(w, http.StatusBadRequest)
				return
			}
			switch body.Name {
			case "hold", "cancel":
				_ = os.WriteFile(enteredFile, []byte(body.Name), 0o600)
				waiting := errors.New("waiting for release")
				if _, err := backoff.Retry(r.Context(), func() (struct{}, error) {
					if _, err := os.Stat(releaseFile); err == nil {
						return struct{}{}, nil
					}
					return struct{}{}, waiting
				}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
					if errors.Is(r.Context().Err(), context.Canceled) {
						_ = os.WriteFile(canceledFile, []byte("1"), 0o600)
					}
					return
				}
			case "timeout":
				<-r.Context().Done()
				return
			}
			n := writes.Add(1)
			web.JSON(w, http.StatusCreated, map[string]any{"name": body.Name, "writes": n}, "/v1/items/"+body.Name)
		}},
	})
	if err := s.Serve(startup); err != nil {
		t.Fatal(err)
	}
}

func TestProtectedRealBearerSlotsTimeoutCancelAndDrain(t *testing.T) {
	if os.Getenv("TEST_PROTECTED_DRAIN") == "1" {
		runProtectedDrainChild(t)
		return
	}
	dir := t.TempDir()
	if err := mtls.Write(dir); err != nil {
		t.Fatal(err)
	}
	provider := identitytest.New(t, "web-client", "protected-api", "items.read items.write")
	if err := os.WriteFile(filepath.Join(dir, "oidc-ca.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: provider.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	listenOn := address(t)
	cmdCtx, cmdCancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cmdCancel()
	cmd := exec.CommandContext(cmdCtx, os.Args[0], "-test.run=^TestProtectedRealBearerSlotsTimeoutCancelAndDrain$")
	cmd.Env = append(os.Environ(),
		"TEST_PROTECTED_DRAIN=1",
		"TEST_PROTECTED_DIR="+dir,
		"TEST_PROTECTED_LISTEN="+listenOn,
		"TEST_PROTECTED_ISSUER="+provider.Issuer,
	)
	var childOut probe.SyncBuffer
	cmd.Stdout, cmd.Stderr = &childOut, &childOut
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := false
	defer func() {
		if !done {
			_ = cmd.Process.Signal(syscall.SIGTERM)
			_ = cmd.Wait()
		}
	}()

	caPEM, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("invalid server ca")
	}
	client := &http.Client{
		Timeout:   4 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: "server.test"}},
	}
	defer client.CloseIdleConnections()

	baseURL := "https://" + listenOn
	readyCtx, cancelReady := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelReady()
	notReady := errors.New("protected server not ready")
	if _, err := backoff.Retry(readyCtx, func() (struct{}, error) {
		resp, err := client.Get(baseURL + "/readyz")
		if err != nil {
			return struct{}{}, err
		}
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			return struct{}{}, nil
		}
		return struct{}{}, notReady
	}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("protected server did not become ready: %s", childOut.String())
	}

	readTok := provider.SignAccess(t, map[string]any{"sub": "reader", "scope": "items.read"})
	writeTok := provider.SignAccess(t, map[string]any{"sub": "writer", "scope": "items.read items.write"})
	sendReq := func(ctx context.Context, method, path, tok, contentType, body string) (int, http.Header, []byte, error) {
		var rdr io.Reader
		if body != "" {
			rdr = strings.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, baseURL+path, rdr)
		if err != nil {
			return 0, nil, nil, err
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		resp, err := client.Do(req)
		if err != nil {
			return 0, nil, nil, err
		}
		raw, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return 0, nil, nil, err
		}
		return resp.StatusCode, resp.Header, raw, nil
	}
	doReq := func(ctx context.Context, method, path, tok, contentType, body string) (int, http.Header, []byte) {
		t.Helper()
		status, hdr, raw, err := sendReq(ctx, method, path, tok, contentType, body)
		if err != nil {
			t.Fatal(err)
		}
		return status, hdr, raw
	}

	for _, tc := range []struct {
		method, path, tok, ctype, body string
		want                           int
		allow, challenge               string
	}{
		{http.MethodGet, "/v1/items/1", "", "", "", 401, "", "Bearer"},
		{http.MethodGet, "/v1/missing", "", "", "", 401, "", "Bearer"},
		{http.MethodDelete, "/v1/items/1", "", "", "", 401, "", "Bearer"},
		{http.MethodPost, "/v1/items", readTok, "application/json", `{"name":"a"}`, 403, "", ""},
		{http.MethodGet, "/v1/missing", readTok, "", "", 404, "", ""},
		{http.MethodDelete, "/v1/items/1", readTok, "", "", 405, "GET", ""},
		{http.MethodPost, "/v1/items", writeTok, "text/plain", `{"name":"a"}`, 415, "", ""},
		{http.MethodPost, "/v1/items", writeTok, "application/json", `{"name":"` + strings.Repeat("a", 300) + `"}`, 413, "", ""},
		{http.MethodPost, "/v1/items", writeTok, "application/json", `{"name":"a","extra":1}`, 400, "", ""},
	} {
		st, h, raw := doReq(t.Context(), tc.method, tc.path, tc.tok, tc.ctype, tc.body)
		if st != tc.want || h.Get("Cache-Control") != "no-store" || h.Get("Allow") != tc.allow || h.Get("WWW-Authenticate") != tc.challenge || h.Get("Location") != "" {
			t.Fatalf("%s %s: got %d header=%v body=%s, want %d allow=%q challenge=%q", tc.method, tc.path, st, h, raw, tc.want, tc.allow, tc.challenge)
		}
	}

	st, h, raw := doReq(t.Context(), http.MethodPost, "/v1/items", writeTok, "application/json", `{"name":"ok"}`)
	if st != http.StatusCreated || h.Get("Location") != "/v1/items/ok" || h.Get("Cache-Control") != "no-store" {
		t.Fatalf("POST ok after rejections = %d %v %s", st, h, raw)
	}

	enteredFile := filepath.Join(dir, "entered")
	releaseFile := filepath.Join(dir, "release")
	canceledFile := filepath.Join(dir, "canceled")

	awaitFile := func(path string, timeout time.Duration, failure func() string) {
		t.Helper()
		waitCtx, cancelWait := context.WithTimeout(t.Context(), timeout)
		defer cancelWait()
		missing := errors.New("marker file missing")
		if _, err := backoff.Retry(waitCtx, func() (struct{}, error) {
			if _, err := os.Stat(path); err == nil {
				return struct{}{}, nil
			}
			return struct{}{}, missing
		}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
			t.Fatal(failure())
		}
	}
	waitEntered := func() {
		t.Helper()
		awaitFile(enteredFile, 3*time.Second, func() string { return "handler did not enter: " + childOut.String() })
	}

	cancelCtx, cancelReq := context.WithCancel(t.Context())
	cancelDone := make(chan error, 1)
	go func() {
		req, err := http.NewRequestWithContext(cancelCtx, http.MethodPost, baseURL+"/v1/items", strings.NewReader(`{"name":"cancel"}`))
		if err != nil {
			cancelDone <- err
			return
		}
		req.Header.Set("Authorization", "Bearer "+writeTok)
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		cancelDone <- err
	}()
	waitEntered()
	cancelReq()
	if err := <-cancelDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled request returned %v, want context.Canceled", err)
	}
	awaitFile(canceledFile, 2*time.Second, func() string { return "handler did not observe client cancellation" })
	reopenCtx, cancelReopen := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancelReopen()
	if _, err := backoff.Retry(reopenCtx, func() (struct{}, error) {
		if readyCode, _, _, readyErr := sendReq(reopenCtx, http.MethodGet, "/readyz", "", "", ""); readyErr == nil && readyCode == http.StatusOK {
			return struct{}{}, nil
		}
		return struct{}{}, notReady
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("admission slot did not reopen after client cancellation: %s", childOut.String())
	}
	_ = os.Remove(enteredFile)

	st, h, _ = doReq(t.Context(), http.MethodPost, "/v1/items", writeTok, "application/json", `{"name":"timeout"}`)
	if st != http.StatusInternalServerError || h.Get("Cache-Control") != "no-store" || h.Get("Traceparent") == "" {
		t.Fatalf("timed out handler returned %d header=%v, want 500 with no-store and Traceparent", st, h)
	}

	st, _, _ = doReq(t.Context(), http.MethodGet, "/v1/items/42", readTok, "", "")
	if st != http.StatusOK {
		t.Fatalf("slot was not released after cancel/timeout: GET returned %d", st)
	}

	type holdReply struct {
		code int
		err  error
	}
	holdRes := make(chan holdReply, 1)
	go func() {
		code, _, _, reqErr := sendReq(t.Context(), http.MethodPost, "/v1/items", writeTok, "application/json", `{"name":"hold"}`)
		holdRes <- holdReply{code: code, err: reqErr}
	}()
	waitEntered()

	for _, tc := range []struct {
		method, path, tok string
		want              int
	}{
		{http.MethodGet, "/v1/items/42", readTok, http.StatusServiceUnavailable},
		{http.MethodGet, "/v1/missing", "", http.StatusServiceUnavailable},
		{http.MethodDelete, "/v1/items/42", readTok, http.StatusServiceUnavailable},
		{http.MethodGet, "/readyz", "", http.StatusServiceUnavailable},
		{http.MethodGet, "/livez", "", http.StatusOK},
	} {
		st, h, raw := doReq(t.Context(), tc.method, tc.path, tc.tok, "", "")
		if st != tc.want || h.Get("Allow") != "" || h.Get("WWW-Authenticate") != "" || h.Get("Cache-Control") != "no-store" {
			t.Fatalf("saturated %s %s: got %d header=%v body=%s, want %d", tc.method, tc.path, st, h, raw, tc.want)
		}
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	probe.WaitClosed(t, listenOn, 1500*time.Millisecond)
	if err := os.WriteFile(releaseFile, []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if reply := <-holdRes; reply.err != nil || reply.code != http.StatusCreated {
		t.Fatalf("in-flight request during drain returned code=%d err=%v, want 201", reply.code, reply.err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("protected server drain failed: %v\n%s", err, childOut.String())
	}
	done = true
}
