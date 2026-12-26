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
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/probe"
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

func (b *syncLogBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buf.Bytes())
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureLogs(t testing.TB) *syncLogBuffer {
	t.Helper()
	buf := &syncLogBuffer{}
	prev := slog.Default()
	slog.SetDefault(local.NewLogger(buf))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

func discardLogs(t testing.TB) {
	t.Helper()
	prev := slog.Default()
	slog.SetDefault(local.NewLogger(io.Discard))
	t.Cleanup(func() { slog.SetDefault(prev) })
}

func testAuthMiddleware(authenticate func(*http.Request) (*http.Request, error)) func(http.Handler) http.Handler {
	if authenticate == nil {
		return nil
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
				defer func() {
					if r.Pattern == "" && authenticated.Pattern != "" {
						r.Pattern = authenticated.Pattern
					}
				}()
				next.ServeHTTP(w, authenticated)
			}
		})
	}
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

func TestProtectedStartup(t *testing.T) {
	c, files := protectedSettings(t)
	unreadyMW := testAuthMiddleware(func(r *http.Request) (*http.Request, error) { return r, nil })
	unreadyCheck := func(context.Context) bool { return false }
	for _, invalid := range []struct {
		mw    func(http.Handler) http.Handler
		ready func(context.Context) bool
	}{
		{},
		{ready: unreadyCheck},
		{ready: func(context.Context) bool { return true }},
		{mw: unreadyMW},
		{mw: unreadyMW, ready: unreadyCheck},
	} {
		if s, err := web.NewWithAuth(t.Context(), c, http.NotFoundHandler(), invalid.mw, invalid.ready, web.WithTLS(files)); s != nil || !errors.Is(err, web.ErrTrust) {
			t.Errorf("missing or unready verifier did not block startup: (%v, %v)", s, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mw := testAuthMiddleware(func(r *http.Request) (*http.Request, error) { return r, nil })
	cancelReady := func(got context.Context) bool {
		cancel()
		if got.Err() != context.Canceled {
			t.Error("verifier did not receive startup cancellation")
		}
		return false
	}
	if s, err := web.NewWithAuth(ctx, c, http.NotFoundHandler(), mw, cancelReady, web.WithTLS(files)); s != nil || !errors.Is(err, context.Canceled) {
		t.Errorf("cancellation during verification returned %v", err)
	}
	neverReady := func(context.Context) bool { t.Error("called verifier after startup deadline"); return true }
	expired, stop := context.WithTimeout(t.Context(), 0)
	defer stop()
	if s, err := web.NewWithAuth(expired, c, http.NotFoundHandler(), mw, neverReady, web.WithTLS(files)); s != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expired startup returned %v", err)
	}
	alwaysReady := func(context.Context) bool { return true }
	for _, offset := range []time.Duration{-2 * time.Hour, 2 * time.Hour} {
		dir := t.TempDir()
		if err := mtls.WriteServer(dir, "server.test", time.Now().Add(offset)); err != nil {
			t.Fatal(err)
		}
		invalid := web.TLS{CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"}
		if s, err := web.NewWithAuth(t.Context(), c, http.NotFoundHandler(), mw, alwaysReady, web.WithTLS(invalid)); s != nil || !errors.Is(err, web.ErrTrust) {
			t.Errorf("accepted server identity with time offset %v", offset)
		}
	}
	for _, invalid := range []local.Server{
		{ListenOn: c.ListenOn, TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 1, ShutdownWaitMillis: 4549},
		{ListenOn: c.ListenOn, TimeoutMillis: 5000, MaxBytes: 4096, MaxConcurrent: 1, ShutdownWaitMillis: 7049},
		{ListenOn: "127.0.0.1:0", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 1, ShutdownWaitMillis: 5000},
	} {
		if s, err := web.NewWithAuth(t.Context(), invalid, http.NotFoundHandler(), mw, alwaysReady, web.WithTLS(files)); s != nil || err == nil {
			t.Errorf("invalid HTTPS settings accepted: %+v", invalid)
		}
	}
}

func TestProtectedRoutingFailures(t *testing.T) {
	c, files := protectedSettings(t)
	checks, readyCalls := 0, 0
	ready := true
	mw := testAuthMiddleware(func(r *http.Request) (*http.Request, error) {
		checks++
		if r.Header.Get("Authorization") == "Bearer panic" {
			panic(marker)
		}
		if _, ok := r.Context().Deadline(); !ok || !trace.SpanContextFromContext(r.Context()).IsValid() {
			t.Error("authentication lost the request deadline or server span")
		}
		if r.Header.Get("Authorization") == "Bearer "+marker {
			return r, nil
		}
		return nil, nil
	})
	readyCheck := func(context.Context) bool {
		readyCalls++
		return ready
	}
	logs := captureLogs(t)
	recorder := oteltest.RecordSpans(t)

	var s *web.Server
	requests := 0
	check := func(method, path string, authorized bool, status int, allow string) {
		t.Helper()
		requests++
		r := httptest.NewRequestWithContext(t.Context(), method, path, nil)
		if authorized {
			r.Header.Set("Authorization", "Bearer "+marker)
		}
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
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
	mux := http.NewServeMux()
	mux.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, _ *http.Request) {
		entries++
		before := checks
		check("POST", "/items/7", true, 503, "")
		check("GET", "/livez", false, 200, "")
		check("GET", "/readyz", false, 503, "")
		if checks != before {
			t.Error("saturated requests or liveness reached the verifier")
		}
		w.WriteHeader(http.StatusNoContent)
	})
	var err error
	s, err = web.NewWithAuth(t.Context(), c, mux, mw, readyCheck, web.WithTLS(files))
	if err != nil {
		t.Fatal(err)
	}
	startupReady := readyCalls
	check("GET", "/items/7", false, 401, "")
	if spans := recorder.Ended(); len(spans) != 1 || spans[0].Name() != "GET unmatched" {
		t.Errorf("unauthenticated denial span = %v, want single GET unmatched span", spans)
	}
	check("POST", "/livez", false, 401, "")
	beforeMatchSpan := len(recorder.Ended())
	check("GET", "/items/7", true, 204, "")
	matchedSpans := recorder.Ended()[beforeMatchSpan:]
	sawItemRoute := false
	for _, sp := range matchedSpans {
		for _, a := range sp.Attributes() {
			if a.Key == attribute.Key("http.route") && a.Value.AsString() == "/items/{id}" {
				sawItemRoute = true
			}
		}
	}
	if !sawItemRoute {
		t.Error("authorized route did not record http.route=/items/{id}")
	}
	if checks != 3 || readyCalls != startupReady {
		t.Errorf("got %d verifications and %d ready probes before /readyz", checks, readyCalls-startupReady)
	}
	ready = false
	check("GET", "/readyz", false, 503, "")
	if readyCalls != startupReady+1 {
		t.Error("readiness did not check current trust")
	}
	for _, method := range []string{"GET", "POST"} {
		requests++
		start, spanStart := len(logs.Bytes()), len(recorder.Ended())
		panicRequest := httptest.NewRequestWithContext(t.Context(), method, "/items/7", nil)
		panicRequest.Header.Set("Authorization", "Bearer panic")
		reply := httptest.NewRecorder()
		s.ServeHTTP(reply, panicRequest)
		if entries != 1 || reply.Code != 500 || reply.Result().Header.Get("Allow") != "" || reply.Result().Header.Get("Traceparent") == "" ||
			!strings.Contains(reply.Body.String(), `"code":"internal"`) ||
			strings.Contains(reply.Body.String(), marker) || strings.Contains(logs.String(), marker) {
			t.Fatalf("unexpected verifier panic response: %d header=%v", reply.Code, reply.Result().Header)
		}
		var event struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
			Span   string `json:"span_id"`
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
		t.Parallel()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.v", "-test.run=^"+t.Name()+"$")
		cmd.Env = append(os.Environ(), "TEST_TERM_BEFORE_SERVING=1")
		out, err := cmd.CombinedOutput()
		if err != nil || !strings.Contains(string(out), "--- PASS: "+t.Name()+" (") {
			t.Fatalf("startup stuck or failed: %v\n%s", err, out)
		}
		return
	}
	c, files := protectedSettings(t)
	runCtx, stop := signal.NotifyContext(t.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	startup, cancel := context.WithTimeout(runCtx, 3*time.Second)
	defer cancel()
	mw := testAuthMiddleware(func(r *http.Request) (*http.Request, error) { return r, nil })
	s, err := web.NewWithAuth(startup, c, http.NotFoundHandler(), mw, func(context.Context) bool { return true }, web.WithTLS(files))
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	<-runCtx.Done()
	if err := s.Serve(runCtx); !errors.Is(err, context.Canceled) {
		t.Fatal("listener started after shutdown", err)
	}
}

func runProtectedDrainChild(t *testing.T) {
	t.Helper()
	dir := os.Getenv("TEST_PROTECTED_DIR")
	listenOn := os.Getenv("TEST_PROTECTED_LISTEN")
	issuerURL := os.Getenv("TEST_PROTECTED_ISSUER")
	slog.SetDefault(local.NewLogger(os.Stdout))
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
		ListenOn: listenOn, TimeoutMillis: 3000, ShutdownWaitMillis: 6000, MaxConcurrent: 1, MaxBytes: 256,
	}
	files := web.TLS{CertFile: filepath.Join(dir, "server.pem"), KeyFile: filepath.Join(dir, "server.key")}
	runCtx, stop := signal.NotifyContext(t.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	startup, cancel := context.WithTimeout(runCtx, 3*time.Second)
	defer cancel()

	releaseFile := filepath.Join(dir, "release")
	canceledFile := filepath.Join(dir, "canceled")
	var writes atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/items/{id}", func(w http.ResponseWriter, r *http.Request) {
		caller, ok := identity.Caller(r.Context())
		if !ok {
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		web.JSON(w, http.StatusOK, map[string]string{"id": r.PathValue("id"), "sub": caller.Subject}, "")
	})
	mux.HandleFunc("POST /v1/items", func(w http.ResponseWriter, r *http.Request) {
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
		case "cancel":
			_ = os.WriteFile(filepath.Join(dir, "entered-cancel"), []byte("cancel"), 0o600)
			<-r.Context().Done()
			if errors.Is(r.Context().Err(), context.Canceled) {
				_ = os.WriteFile(canceledFile, []byte("1"), 0o600)
			}
			return
		case "hold":
			_ = os.WriteFile(filepath.Join(dir, "entered-hold"), []byte("hold"), 0o600)
			waiting := errors.New("waiting for release")
			if _, err := backoff.Retry(r.Context(), func() (struct{}, error) {
				if _, err := os.Stat(releaseFile); err == nil {
					return struct{}{}, nil
				}
				return struct{}{}, waiting
			}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
				return
			}
		case "timeout":
			<-r.Context().Done()
			return
		}
		n := writes.Add(1)
		web.JSON(w, http.StatusCreated, map[string]any{"name": body.Name, "writes": n}, "/v1/items/"+body.Name)
	})
	s, err := web.NewWithAuth(startup, srvCfg, mux, auth, func(ctx context.Context) bool { return trust.Ready(ctx) == nil }, web.WithTLS(files))
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := s.Serve(runCtx); err != nil {
		t.Fatal(err)
	}
}

type protectedDrainEnv struct {
	dir      string
	listenOn string
	baseURL  string
	child    *probe.Process
	client   *http.Client
	readTok  string
	writeTok string
}

func startProtectedDrainEnv(t *testing.T) *protectedDrainEnv {
	t.Helper()
	dir := t.TempDir()
	if err := mtls.Write(dir); err != nil {
		t.Fatal(err)
	}
	provider := identitytest.New(t, "web-client", "protected-api", "items.read items.write")
	if err := os.WriteFile(filepath.Join(dir, "oidc-ca.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: provider.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	listenOn := address(t)
	child := probe.StartProcess(t, probe.ProcessConfig{
		Env: append(os.Environ(),
			"TEST_PROTECTED_DRAIN=1",
			"TEST_PROTECTED_DIR="+dir,
			"TEST_PROTECTED_LISTEN="+listenOn,
			"TEST_PROTECTED_ISSUER="+provider.Issuer,
		),
		WaitDelay: 5 * time.Second,
	}, os.Args[0], "-test.v", "-test.run=^"+t.Name()+"$")

	caPEM, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("invalid server ca")
	}
	client := &http.Client{
		Timeout:   6 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: "server.test"}},
	}
	t.Cleanup(client.CloseIdleConnections)

	env := &protectedDrainEnv{
		dir:      dir,
		listenOn: listenOn,
		baseURL:  "https://" + listenOn,
		child:    child,
		client:   client,
		readTok:  provider.SignAccess(t, map[string]any{"sub": "reader", "scope": "items.read"}),
		writeTok: provider.SignAccess(t, map[string]any{"sub": "writer", "scope": "items.read items.write"}),
	}
	env.awaitReady(t, 5*time.Second, "protected server did not become ready")
	return env
}

func (e *protectedDrainEnv) sendReq(ctx context.Context, method, path, tok, contentType, body string) (int, http.Header, []byte, error) {
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, e.baseURL+path, rdr)
	if err != nil {
		return 0, nil, nil, err
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := e.client.Do(req)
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

func (e *protectedDrainEnv) doReq(t *testing.T, ctx context.Context, method, path, tok, contentType, body string) (int, http.Header, []byte) {
	t.Helper()
	status, hdr, raw, err := e.sendReq(ctx, method, path, tok, contentType, body)
	if err != nil {
		t.Fatal(err)
	}
	return status, hdr, raw
}

func (e *protectedDrainEnv) awaitReady(t *testing.T, timeout time.Duration, failure string) {
	t.Helper()
	readyCtx, cancelReady := context.WithTimeout(t.Context(), timeout)
	defer cancelReady()
	notReady := errors.New("protected server not ready")
	if _, err := backoff.Retry(readyCtx, func() (struct{}, error) {
		select {
		case <-e.child.Done():
			return struct{}{}, backoff.Permanent(errors.New("protected server exited early"))
		default:
		}
		code, _, _, err := e.sendReq(readyCtx, http.MethodGet, "/readyz", "", "", "")
		if err != nil {
			return struct{}{}, err
		}
		if code == http.StatusOK {
			return struct{}{}, nil
		}
		return struct{}{}, notReady
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("%s: %v\n%s", failure, err, e.child.Output())
	}
}

func (e *protectedDrainEnv) awaitFile(t *testing.T, name string, timeout time.Duration, failure string) {
	t.Helper()
	path := filepath.Join(e.dir, name)
	waitCtx, cancelWait := context.WithTimeout(t.Context(), timeout)
	defer cancelWait()
	missing := errors.New("marker file missing")
	if _, err := backoff.Retry(waitCtx, func() (struct{}, error) {
		select {
		case <-e.child.Done():
			return struct{}{}, backoff.Permanent(errors.New("protected server exited early"))
		default:
		}
		if _, err := os.Stat(path); err == nil {
			return struct{}{}, nil
		}
		return struct{}{}, missing
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("%s: %v\n%s", failure, err, e.child.Output())
	}
}

func (e *protectedDrainEnv) verifyAuthAndStatusMatrix(t *testing.T) {
	t.Helper()
	for _, tc := range []struct {
		method, path, tok, ctype, body string
		want                           int
		allow, challenge               string
	}{
		{http.MethodGet, "/v1/items/1", "", "", "", 401, "", "Bearer"},
		{http.MethodGet, "/v1/missing", "", "", "", 401, "", "Bearer"},
		{http.MethodDelete, "/v1/items/1", "", "", "", 401, "", "Bearer"},
		{http.MethodPost, "/v1/items", e.readTok, "application/json", `{"name":"a"}`, 403, "", ""},
		{http.MethodGet, "/v1/missing", e.readTok, "", "", 404, "", ""},
		{http.MethodDelete, "/v1/items/1", e.readTok, "", "", 405, "GET, HEAD", ""},
	} {
		st, h, raw := e.doReq(t, t.Context(), tc.method, tc.path, tc.tok, tc.ctype, tc.body)
		if st != tc.want || h.Get("Cache-Control") != "no-store" || h.Get("Allow") != tc.allow || h.Get("WWW-Authenticate") != tc.challenge || h.Get("Location") != "" {
			t.Fatalf("%s %s: got %d header=%v body=%s, want %d allow=%q challenge=%q", tc.method, tc.path, st, h, raw, tc.want, tc.allow, tc.challenge)
		}
	}

	st, h, raw := e.doReq(t, t.Context(), http.MethodPost, "/v1/items", e.writeTok, "application/json", `{"name":"ok"}`)
	if st != http.StatusCreated || h.Get("Location") != "/v1/items/ok" || h.Get("Cache-Control") != "no-store" {
		t.Fatalf("POST ok after rejections = %d %v %s", st, h, raw)
	}
}

func (e *protectedDrainEnv) verifyClientCancelReleasesSlot(t *testing.T) {
	t.Helper()
	type cancelReply struct {
		code int
		raw  []byte
		err  error
	}
	cancelCtx, cancelReq := context.WithCancel(t.Context())
	cancelDone := make(chan cancelReply, 1)
	var wg sync.WaitGroup
	wg.Go(func() {
		code, _, raw, reqErr := e.sendReq(cancelCtx, http.MethodPost, "/v1/items", e.writeTok, "application/json", `{"name":"cancel"}`)
		cancelDone <- cancelReply{code: code, raw: raw, err: reqErr}
	})
	defer func() {
		cancelReq()
		wg.Wait()
	}()

	e.awaitFile(t, "entered-cancel", 3*time.Second, "cancel handler did not enter")
	cancelReq()
	if reply := <-cancelDone; !errors.Is(reply.err, context.Canceled) {
		t.Fatalf("canceled request returned code=%d body=%s err=%v, want context.Canceled\n%s", reply.code, reply.raw, reply.err, e.child.Output())
	}
	e.awaitFile(t, "canceled", 2*time.Second, "handler did not observe client cancellation")
	e.awaitReady(t, 2*time.Second, "admission slot did not reopen after client cancellation")
}

func (e *protectedDrainEnv) verifyHandlerTimeoutReleasesSlot(t *testing.T) {
	t.Helper()
	st, h, _ := e.doReq(t, t.Context(), http.MethodPost, "/v1/items", e.writeTok, "application/json", `{"name":"timeout"}`)
	if st != http.StatusInternalServerError || h.Get("Cache-Control") != "no-store" || h.Get("Traceparent") == "" {
		t.Fatalf("timed out handler returned %d header=%v, want 500 with no-store and Traceparent", st, h)
	}

	st, _, _ = e.doReq(t, t.Context(), http.MethodGet, "/v1/items/42", e.readTok, "", "")
	if st != http.StatusOK {
		t.Fatalf("slot was not released after cancel/timeout: GET returned %d", st)
	}
}

func (e *protectedDrainEnv) verifySaturationAndGracefulDrain(t *testing.T) {
	t.Helper()
	type holdReply struct {
		code int
		err  error
	}
	holdCtx, cancelHold := context.WithCancel(t.Context())
	holdRes := make(chan holdReply, 1)
	var wg sync.WaitGroup
	wg.Go(func() {
		code, _, _, reqErr := e.sendReq(holdCtx, http.MethodPost, "/v1/items", e.writeTok, "application/json", `{"name":"hold"}`)
		holdRes <- holdReply{code: code, err: reqErr}
	})
	defer func() {
		cancelHold()
		wg.Wait()
	}()

	e.awaitFile(t, "entered-hold", 3*time.Second, "hold handler did not enter")

	for _, tc := range []struct {
		method, path, tok string
		want              int
	}{
		{http.MethodGet, "/v1/items/42", e.readTok, http.StatusServiceUnavailable},
		{http.MethodGet, "/v1/missing", "", http.StatusServiceUnavailable},
		{http.MethodDelete, "/v1/items/42", e.readTok, http.StatusServiceUnavailable},
		{http.MethodGet, "/readyz", "", http.StatusServiceUnavailable},
		{http.MethodGet, "/livez", "", http.StatusOK},
	} {
		st, h, raw := e.doReq(t, t.Context(), tc.method, tc.path, tc.tok, "", "")
		if st != tc.want || h.Get("Allow") != "" || h.Get("WWW-Authenticate") != "" || h.Get("Cache-Control") != "no-store" {
			t.Fatalf("saturated %s %s: got %d header=%v body=%s, want %d", tc.method, tc.path, st, h, raw, tc.want)
		}
	}

	if err := e.child.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	probe.WaitClosed(t, e.listenOn, 1500*time.Millisecond)
	if err := os.WriteFile(filepath.Join(e.dir, "release"), []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if reply := <-holdRes; reply.err != nil || reply.code != http.StatusCreated {
		t.Fatalf("in-flight request during drain returned code=%d err=%v, want 201", reply.code, reply.err)
	}
	waitCtx, cancelWait := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancelWait()
	if err := e.child.WaitContext(waitCtx); err != nil {
		t.Fatalf("protected server drain failed: %v\n%s", err, e.child.Output())
	}
	if out := e.child.Output(); !strings.Contains(out, "--- PASS: "+t.Name()+" (") {
		t.Fatalf("protected server child did not report pass:\n%s", out)
	}
}

func TestProtectedRealBearerSlotsTimeoutCancelAndDrain(t *testing.T) {
	if os.Getenv("TEST_PROTECTED_DRAIN") == "1" {
		runProtectedDrainChild(t)
		return
	}
	t.Parallel()
	env := startProtectedDrainEnv(t)
	env.verifyAuthAndStatusMatrix(t)
	env.verifyClientCancelReleasesSlot(t)
	env.verifyHandlerTimeoutReleasesSlot(t)
	env.verifySaturationAndGracefulDrain(t)
}
