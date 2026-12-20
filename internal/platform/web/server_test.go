package web_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/web"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/rest"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func config() local.Config {
	return local.Config{
		Profile: "local", ListenOn: "127.0.0.1:8080",
		TimeoutMillis: 100, MaxBytes: 256, MaxConcurrent: 1,
	}
}

func mounted(t *testing.T, ready func(context.Context) bool, routes ...rest.Route) http.HandlerFunc {
	t.Helper()
	server, err := web.New("test", config(), ready)
	if err != nil {
		t.Fatal(err)
	}
	server.AddRoutes(routes)
	router, err := rest.NewServerless(server)
	if err != nil {
		t.Fatal(err)
	}
	return router.Serve
}

func get(serve http.HandlerFunc, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	serve(w, httptest.NewRequest(http.MethodGet, path, nil))
	return w
}

func TestLocalServer(t *testing.T) {
	c := config()
	c.ListenOn = "0.0.0.0:8080"
	if _, err := web.New("test", c, nil); err == nil {
		t.Fatal("accepted a non-loopback listener")
	}
	if got := get(mounted(t, nil), "/readyz").Code; got != 200 {
		t.Fatalf("local readiness returned %d", got)
	}
	peerReady := false
	serve := mounted(t, func(ctx context.Context) bool {
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("unbounded readiness check")
		}
		return peerReady
	})
	checkProblem(t, get(serve, "/readyz"), 503, "unavailable")
	if get(serve, "/livez").Code != 200 {
		t.Fatal("peer failure affected liveness")
	}
	peerReady = true
	if get(serve, "/readyz").Code != 200 {
		t.Fatal("readiness did not recover")
	}
}

func TestAdmissionHeldAcrossRoutesUntilHandlerReturns(t *testing.T) {
	expired, release := make(chan struct{}), make(chan struct{})
	done := make(chan *httptest.ResponseRecorder, 1)
	serve := mounted(t, nil,
		rest.Route{Method: "GET", Path: "/slow", Handler: func(w http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
			close(expired)
			<-release
		}},
		rest.Route{Method: "GET", Path: "/other", Handler: func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(204)
		}},
	)
	go func() {
		done <- get(serve, "/slow")
	}()
	select {
	case <-expired:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("handler did not receive a deadline")
	}
	w := get(serve, "/other")
	live := get(serve, "/livez")
	close(release)
	checkProblem(t, <-done, 408, "request_timeout")
	checkProblem(t, w, 503, "unavailable")
	if live.Code != 200 || get(serve, "/other").Code != 204 {
		t.Fatal("liveness failed under load or admission did not recover")
	}
}

func TestHandlerCanRejectBeforeBodyProcessing(t *testing.T) {
	serve := mounted(t, nil, rest.Route{Method: "POST", Path: "/", Handler: func(w http.ResponseWriter, r *http.Request) {
		web.Problem(w, 401)
	}})
	body := strings.NewReader(strings.Repeat("x", 512))
	r := httptest.NewRequest("POST", "/", body)
	r.Header.Set("Content-Encoding", "gzip")
	w := httptest.NewRecorder()
	serve(w, r)
	checkProblem(t, w, 401, "unauthorized")
	if body.Len() != 512 {
		t.Fatal("body was read before authorization")
	}
}

func TestCallerCancellationReachesHandler(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	serve := mounted(t, nil, rest.Route{Method: "GET", Path: "/", Handler: func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1")
		w.Header().Set("X-Private", "secret")
		cancel()
		if r.Context().Err() != context.Canceled {
			t.Fatal("request lost its caller context")
		}
	}})
	w := httptest.NewRecorder()
	serve(w, httptest.NewRequestWithContext(ctx, "GET", "/", nil))
	checkProblem(t, w, 408, "request_timeout")
	if w.Header().Get("Content-Length") != "" || w.Header().Get("X-Private") != "" {
		t.Fatal("cancellation published pending response headers")
	}
}

func TestEarlyHintsDoNotCommitFinalResponse(t *testing.T) {
	server := httptest.NewServer(mounted(t, nil, rest.Route{Method: "GET", Path: "/", Handler: func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusEarlyHints)
		panic("private")
	}}))
	defer server.Close()
	checkResponses(t, server, "GET / HTTP/1.1\r\nHost: local\r\n\r\n", 103, 500)
}

func TestPanicAfterCommitAbortsWithoutAppendingProblem(t *testing.T) {
	for _, prefix := range []string{"", "partial"} {
		t.Run("committed"+prefix, func(t *testing.T) {
			serve := mounted(t, nil, rest.Route{Method: "GET", Path: "/", Handler: func(w http.ResponseWriter, r *http.Request) {
				if prefix == "" {
					w.WriteHeader(http.StatusOK)
				} else {
					_, _ = io.WriteString(w, prefix)
				}
				panic("private")
			}})
			w := httptest.NewRecorder()
			defer func() {
				if recover() != http.ErrAbortHandler || w.Body.String() != prefix {
					t.Fatal("committed response was not safely aborted")
				}
			}()
			serve(w, httptest.NewRequest("GET", "/", nil))
		})
	}
}

func TestMountedRequestsLogOnlySafeFields(t *testing.T) {
	serve := mounted(t, nil, rest.Route{Method: "POST", Path: "/example", Handler: func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Private", "secret")
		panic("secret")
	}})
	var logs bytes.Buffer
	defer logx.SetWriter(logx.Reset())
	logx.SetWriter(logx.NewWriter(&logs))
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	for _, tc := range []struct {
		method, target string
		status         int
		code           string
	}{
		{"GET", "/livez?secret", 200, ""},
		{"GET", "/secret", 404, "not_found"},
		{"GET", "/example?secret", 405, "method_not_allowed"},
		{"POST", "/example?secret", 500, "internal"},
	} {
		r := httptest.NewRequest(tc.method, tc.target, strings.NewReader("secret"))
		r.Header.Set("Authorization", "secret")
		r.Header.Set("Traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
		r.Header.Set("Tracestate", "test=secret")
		w := httptest.NewRecorder()
		logs.Reset()
		serve(w, r)
		if tc.status != http.StatusOK {
			checkProblem(t, w, tc.status, tc.code)
		} else if w.Code != tc.status {
			t.Fatalf("got %d for liveness", w.Code)
		}
		if tc.status == 405 && w.Header().Get("Allow") != "POST" {
			t.Fatal("missing allowed method")
		}
		if strings.Contains(fmt.Sprint(w.Header(), w.Body, logs.String()), "secret") {
			t.Fatalf("request data exposed for %d", tc.status)
		}
		if strings.Count(logs.String(), traceID) != 1 {
			t.Fatalf("expected one correlated log for %d, got %s", tc.status, logs.String())
		}
	}
}

type unavailableExporter struct{}

func (unavailableExporter) ExportSpans(context.Context, []sdktrace.ReadOnlySpan) error {
	return errors.New("private-marker")
}

func (unavailableExporter) Shutdown(context.Context) error { return nil }

func TestRecordedSpansExcludeUntrustedRequestData(t *testing.T) {
	mounted(t, nil)
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder), sdktrace.WithSyncer(unavailableExporter{}))
	defer func() {
		if err := provider.Shutdown(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	defer otel.SetTracerProvider(otel.GetTracerProvider())
	otel.SetTracerProvider(provider)
	const marker = "private-marker"
	var logs bytes.Buffer
	defer logx.SetWriter(logx.Reset())
	logx.SetWriter(logx.NewWriter(&logs))
	var server http.Server
	serve := mounted(t, nil, rest.Route{Method: "GET", Path: "/items/:id", Handler: func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("q") != marker || r.Header.Get("Authorization") != marker || r.Host != marker {
			t.Error("observability changed the handler input")
		}
		overload := get(server.Handler.ServeHTTP, "/items/"+marker)
		checkProblem(t, overload, 503, "unavailable")
		w.WriteHeader(204)
	}})
	server.Handler = serve
	web.Options(config())(&server)
	for _, tc := range []struct {
		target, method string
		status         int
	}{
		{"/" + marker, "GET", 404},
		{"/items/" + marker, marker, 405},
		{"/items/" + marker, "GET", 204},
	} {
		r := httptest.NewRequest(tc.method, tc.target+"?q="+marker, nil)
		r.Host = marker
		for _, k := range []string{"User-Agent", "Authorization", "X-Forwarded-For", "Cookie", "Idempotency-Key", "Baggage"} {
			r.Header.Set(k, marker)
		}
		w := httptest.NewRecorder()
		server.Handler.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Errorf("got %d, want %d", w.Code, tc.status)
		}
	}
	spans := recorder.Ended()
	if strings.Contains(logs.String(), marker) || !strings.Contains(logs.String(), "telemetry delivery failed") {
		t.Fatal("expected a classified export failure without private data")
	}
	if len(spans) != 4 {
		t.Fatalf("got %d spans, want one per request", len(spans))
	}
	for _, span := range spans {
		if strings.Contains(fmt.Sprint(span.Name(), span.Attributes(), span.Status(), span.Events()), marker) {
			t.Error("found private marker in recorded span")
		}
	}
}

func TestSlowUploadStopsBeforeWriteDeadline(t *testing.T) {
	serve := mounted(t, nil, rest.Route{Method: "POST", Path: "/", Handler: func(w http.ResponseWriter, r *http.Request) {
		web.Decode(w, r, config().MaxBytes, &input{})
	}})
	server := httptest.NewUnstartedServer(serve)
	web.Options(config())(server.Config)
	if server.Config.WriteTimeout <= server.Config.ReadTimeout || server.Config.IdleTimeout <= 0 || server.Config.IdleTimeout > time.Minute {
		t.Fatal("expected a bounded idle interval and time to write after a stalled upload")
	}
	server.Start()
	defer server.Close()
	request := "POST / HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{"
	checkResponses(t, server, request, 408)
}

func TestAllowUsesCleanedPathAndAllRegisteredMethods(t *testing.T) {
	serve := mounted(t, nil,
		rest.Route{Method: "POST", Path: "/input", Handler: http.NotFound},
		rest.Route{Method: "PUT", Path: "/input/", Handler: http.NotFound},
	)
	w := get(serve, "/alias/../input/")
	checkProblem(t, w, 405, "method_not_allowed")
	if got := w.Header().Get("Allow"); got != "POST, PUT" {
		t.Errorf("Allow = %q, want POST, PUT", got)
	}
}

func TestProbesRespondBeforeRequestBodyArrives(t *testing.T) {
	server := httptest.NewUnstartedServer(mounted(t, nil))
	c := config()
	c.TimeoutMillis = 2000
	web.Options(c)(server.Config)
	server.Start()
	defer server.Close()
	for path, framing := range map[string]string{"livez": "Content-Length: 2", "readyz": "Transfer-Encoding: chunked"} {
		t.Run(path, func(t *testing.T) {
			request := "GET /" + path + " HTTP/1.1\r\nHost: local\r\n" + framing + "\r\n\r\n"
			checkResponses(t, server, request, 200)
		})
	}
}

func TestDenyBeforeAnnouncedBodyArrives(t *testing.T) {
	server := httptest.NewUnstartedServer(mounted(t, nil, rest.Route{Method: "POST", Path: "/protected", Handler: func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" {
			w.Header().Set("WWW-Authenticate", "Bearer")
			web.Problem(w, 401)
			return
		}
		web.Problem(w, 403)
	}}))
	c := config()
	c.TimeoutMillis = 2000
	web.Options(c)(server.Config)
	server.Start()
	defer server.Close()
	for _, framing := range []string{"Content-Length: 2", "Transfer-Encoding: chunked"} {
		start := "POST /protected HTTP/1.1\r\nHost: local\r\n" + framing + "\r\n"
		checkResponses(t, server, start+"\r\n", 401)
		checkResponses(t, server, start+"Authorization: Bearer denied\r\n\r\n", 403)
	}
}

func checkResponses(t *testing.T, server *httptest.Server, request string, statuses ...int) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", server.Listener.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	for _, status := range statuses {
		resp, err := http.ReadResponse(reader, nil)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || status == 408 && !bytes.Contains(body, []byte(`"request_timeout"`)) {
			t.Fatalf("incomplete response for %d: %s (%v)", status, body, err)
		}
		if resp.StatusCode != status {
			t.Fatalf("got %s, expected %d", resp.Status, status)
		}
		if status == 401 && resp.Header.Get("WWW-Authenticate") != "Bearer" {
			t.Fatal("missing challenge")
		}
		if status >= 400 && resp.Header.Get("Content-Type") != "application/problem+json" {
			t.Fatalf("missing problem for %d", status)
		}
	}
}
