package contract_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/rest"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/mtls"
)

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
	v := web.Verifier{
		Ready: func(context.Context) bool {
			probes++
			return usable
		},
		Authenticate: func(r *http.Request) (*http.Request, error) {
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
	}
	for _, invalid := range []web.Verifier{{}, {Ready: v.Ready}, {Authenticate: v.Authenticate}, v} {
		if _, err := web.NewProtected(t.Context(), "protected", c, files, invalid, nil); !errors.Is(err, web.ErrTrust) {
			t.Fatal("missing verification did not block startup")
		}
	}
	usable = true
	s, err := web.NewProtected(t.Context(), "protected", c, files, v, nil)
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
	v := web.Verifier{
		Ready: func(got context.Context) bool {
			cancel()
			if got.Err() != context.Canceled {
				t.Error("verifier did not receive startup cancellation")
			}
			return false
		},
		Authenticate: func(r *http.Request) (*http.Request, error) { return r, nil },
	}
	if s, err := web.NewProtected(ctx, "canceled", c, files, v, nil); s != nil || !errors.Is(err, context.Canceled) {
		t.Errorf("cancellation during verification returned %v", err)
	}
	v.Ready = func(context.Context) bool { t.Error("called verifier after startup deadline"); return true }
	expired, stop := context.WithTimeout(t.Context(), 0)
	defer stop()
	if s, err := web.NewProtected(expired, "expired", c, files, v, nil); s != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expired startup returned %v", err)
	}
	v.Ready = func(context.Context) bool { return true }
	for _, offset := range []time.Duration{-2 * time.Hour, 2 * time.Hour} {
		dir := t.TempDir()
		if err := mtls.WriteServer(dir, "server.test", time.Now().Add(offset)); err != nil {
			t.Fatal(err)
		}
		invalid := web.TLS{CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"}
		if s, err := web.NewProtected(t.Context(), "invalid", c, invalid, v, nil); s != nil || !errors.Is(err, web.ErrTrust) {
			t.Errorf("accepted server identity with time offset %v", offset)
		}
	}
	for _, invalid := range []local.Server{
		{ListenOn: c.ListenOn, TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 1, ShutdownWaitMillis: 4549},
		{ListenOn: c.ListenOn, TimeoutMillis: 5000, MaxBytes: 4096, MaxConcurrent: 1, ShutdownWaitMillis: 7049},
		{ListenOn: "127.0.0.1:0", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 1, ShutdownWaitMillis: 5000},
	} {
		if s, err := web.NewProtected(t.Context(), "invalid", invalid, files, v, nil); s != nil || err == nil {
			t.Errorf("invalid HTTPS settings accepted: %+v", invalid)
		}
	}
}

func TestProtectedRoutingFailures(t *testing.T) {
	c, files := protectedSettings(t)
	checks := 0
	var verificationError error
	v := web.Verifier{
		Ready: func(context.Context) bool { return true },
		Authenticate: func(r *http.Request) (*http.Request, error) {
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
	}
	s, err := web.NewProtected(t.Context(), "protected", c, files, v, nil)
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
		if entries != 1 || reply.Code != 500 || reply.Result().Header.Get("Allow") != "" || !strings.Contains(reply.Body.String(), `"code":"internal"`) ||
			strings.Contains(reply.Body.String(), marker) || strings.Contains(logs.String(), marker) {
			t.Fatalf("unexpected verifier panic response: %d", reply.Code)
		}
		var event struct {
			Status     int
			Code, Span string
			Panic      bool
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
	v := web.Verifier{Ready: func(context.Context) bool { return true }, Authenticate: func(r *http.Request) (*http.Request, error) { return r, nil }}
	s, err := web.NewProtected(ctx, "stopping", c, files, v, nil)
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
