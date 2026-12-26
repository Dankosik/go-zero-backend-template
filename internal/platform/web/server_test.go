package web_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/otelconfig"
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

func discardLogs(t testing.TB) {
	t.Helper()
	prev := slog.Default()
	slog.SetDefault(local.NewLogger(io.Discard))
	t.Cleanup(func() { slog.SetDefault(prev) })
}

func config() local.Config {
	return local.Config{
		Profile: "local", ListenOn: "127.0.0.1:8080",
		TimeoutMillis: 100, MaxBytes: 256, MaxConcurrent: 1,
	}
}

func mounted(t *testing.T, ready func(context.Context) bool, register func(*http.ServeMux), opts ...web.Option) *web.Server {
	t.Helper()
	return mountConfig(t, config(), ready, register, opts...)
}

func mountConfig(t *testing.T, c local.Config, ready func(context.Context) bool, register func(*http.ServeMux), opts ...web.Option) *web.Server {
	t.Helper()
	mux := http.NewServeMux()
	if register != nil {
		register(mux)
	}
	allOpts := make([]web.Option, 0, len(opts)+1)
	if ready != nil {
		allOpts = append(allOpts, web.WithReady(ready))
	}
	allOpts = append(allOpts, opts...)
	server, err := web.New(c.Server(), mux, allOpts...)
	if err != nil {
		t.Fatal(err)
	}
	return server
}

func get(h http.Handler, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, http.NoBody))
	return w
}

func TestUninitializedServer(t *testing.T) {
	var s web.Server
	checkProblem(t, get(&s, "/"), http.StatusInternalServerError, "internal")
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := s.Serve(ctx); err == nil || ctx.Err() != nil {
		t.Fatalf("Serve returned %v with context %v", err, ctx.Err())
	}
}

func TestLocalServer(t *testing.T) {
	c := config()
	c.TimeoutMillis = 1000
	checked := false
	serveReady := mountConfig(t, c, func(ctx context.Context) bool {
		checked = true
		deadline, ok := ctx.Deadline()
		return ok && time.Until(deadline) <= 250*time.Millisecond && ctx.Err() == nil
	}, nil)
	if get(serveReady, "/readyz").Code != 200 || !checked {
		t.Fatal("readiness exceeded its separate 250 ms budget")
	}
	if _, err := web.New(c.Server(), nil); err == nil {
		t.Fatal("accepted nil handler")
	}
	bad := c
	bad.ListenOn = "not-an-addr"
	if _, err := web.New(bad.Server(), http.NewServeMux()); err == nil {
		t.Fatal("accepted invalid listen address")
	}
	withoutChecks := mounted(t, nil, nil)
	if got := get(withoutChecks, "/readyz").Code; got != 200 {
		t.Fatalf("local readiness returned %d", got)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w := httptest.NewRecorder()
	withoutChecks.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/readyz", http.NoBody))
	checkProblem(t, w, http.StatusServiceUnavailable, "unavailable")
	peerReady := false
	serve := mounted(t, func(ctx context.Context) bool {
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("unbounded readiness check")
		}
		return peerReady
	}, nil)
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
	serve := mounted(t, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("GET /slow", func(w http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
			close(expired)
			<-release
		})
		mux.HandleFunc("GET /other", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		})
	})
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
	ready := get(serve, "/readyz")
	live := get(serve, "/livez")
	close(release)
	checkProblem(t, <-done, 500, "internal")
	checkProblem(t, w, 503, "unavailable")
	checkProblem(t, ready, 503, "unavailable")
	if live.Code != 200 || get(serve, "/other").Code != 204 {
		t.Fatal("liveness failed under load or admission did not recover")
	}
}

func TestHandlerCanRejectBeforeBodyProcessing(t *testing.T) {
	serve := mounted(t, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("POST /{$}", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			web.Problem(w, 401)
		})
	})
	body := strings.NewReader(strings.Repeat("x", 512))
	r := httptest.NewRequest(http.MethodPost, "/", body)
	r.Header.Set("Content-Encoding", "gzip")
	w := httptest.NewRecorder()
	serve.ServeHTTP(w, r)
	checkProblem(t, w, 401, "unauthorized")
	if body.Len() != 512 {
		t.Fatal("body was read before authorization")
	}
}

func TestCallerCancellationReachesHandler(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	serve := mounted(t, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("POST /{$}", func(w http.ResponseWriter, r *http.Request) {
			if !web.Decode(w, r, config().MaxBytes, &input{}) {
				t.Fatal("valid upload rejected")
			}
			w.Header().Set("Content-Length", "1")
			w.Header().Set("X-Private", "secret")
			cancel(errors.New("secret"))
			if r.Context().Err() != context.Canceled {
				t.Fatal("request lost its caller context")
			}
		})
	})
	logs := captureLogs(t)
	w := httptest.NewRecorder()
	serve.ServeHTTP(w, request("{}").WithContext(ctx))
	checkProblem(t, w, 500, "internal")
	if w.Header().Get("Content-Length") != "" || w.Header().Get("X-Private") != "" {
		t.Fatal("cancellation published pending response headers")
	}
	var event struct {
		Status  int    `json:"status"`
		Context string `json:"context"`
	}
	if json.Unmarshal(logs.Bytes(), &event) != nil || event.Status != w.Code || event.Context != context.Canceled.Error() || strings.Contains(logs.String(), "secret") {
		t.Errorf("expected a single safe cancellation event, got %s", logs.String())
	}
}

func TestCanceledUploadDoesNotPublishDecodedInput(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	expired, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer stop()
	for _, parent := range []context.Context{ctx, expired} {
		w := httptest.NewRecorder()
		const payload = `{"count":1}`
		body := strings.NewReader(payload)
		r := httptest.NewRequestWithContext(parent, "POST", "/", body)
		r.Header.Set("Content-Type", "application/json")
		var dst input
		if web.Decode(w, r, config().MaxBytes, &dst) || dst.Count != nil || body.Len() != len(payload) {
			t.Errorf("read or published input after %v", parent.Err())
		}
		checkProblem(t, w, 500, "internal")
	}
}

type cancelOnRead struct {
	cancel context.CancelFunc
	err    error
}

func (b cancelOnRead) Read(p []byte) (int, error) {
	b.cancel()
	return copy(p, `{"count":1}`), b.err
}

func TestCancellationDuringBodyRead(t *testing.T) {
	for _, tc := range []struct {
		limit  int64
		err    error
		status int
		code   string
	}{
		{256, io.EOF, 500, "internal"},
		{256, io.ErrUnexpectedEOF, 500, "internal"},
		{256, os.ErrDeadlineExceeded, 408, "request_timeout"},
		{10, io.EOF, 413, "too_large"},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		r := request("").WithContext(ctx)
		r.Body = io.NopCloser(cancelOnRead{cancel, tc.err})
		r.ContentLength = -1
		w := httptest.NewRecorder()
		if tc.status != 413 {
			w.Header().Set("X-Private", "secret")
		}
		var dst input
		ok := web.Decode(w, r, tc.limit, &dst)
		cancel()
		if ok || dst.Count != nil || w.Header().Get("X-Private") != "" {
			t.Fatalf("published canceled input or pending headers on %v with limit %d", tc.err, tc.limit)
		}
		checkProblem(t, w, tc.status, tc.code)
	}
}

func TestHandlerDeadlineCapsLongerParent(t *testing.T) {
	serve := mounted(t, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
			deadline, ok := r.Context().Deadline()
			if !ok || time.Until(deadline) > 100*time.Millisecond {
				t.Fatalf("handler deadline = %v, want at most 100ms from admission", deadline)
			}
			w.WriteHeader(http.StatusNoContent)
		})
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
	defer cancel()
	w := httptest.NewRecorder()
	serve.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", http.NoBody))
	if w.Code != http.StatusNoContent {
		t.Fatalf("handler returned %d", w.Code)
	}
}

func TestDeadlinePreservesServiceResponse(t *testing.T) {
	serve := mounted(t, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("POST /{outcome}", func(w http.ResponseWriter, r *http.Request) {
			if !web.Decode(w, r, config().MaxBytes, &input{}) {
				t.Fatal("valid upload rejected")
			}
			outcome := r.PathValue("outcome")
			if outcome == "committed" {
				w.WriteHeader(http.StatusAccepted)
				_, _ = io.WriteString(w, "accepted")
			}
			<-r.Context().Done()
			switch outcome {
			case "success":
				w.WriteHeader(http.StatusCreated)
			case "unknown":
				web.OutcomeUnknown(w)
			}
		})
	})
	upload := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := request("{}")
		r.URL.Path = path
		serve.ServeHTTP(w, r)
		return w
	}
	if w := upload("/committed"); w.Code != http.StatusAccepted || w.Body.String() != "accepted" {
		t.Fatalf("changed committed response: %d %s", w.Code, w.Body)
	}
	if w := upload("/success"); w.Code != http.StatusCreated {
		t.Fatalf("changed success to %d", w.Code)
	}
	checkProblem(t, upload("/unknown"), 500, "outcome_unknown")
	checkProblem(t, upload("/none"), 500, "internal")
}

func TestEmptyWriteDoesNotInventContentType(t *testing.T) {
	serve := mounted(t, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("GET /empty", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(nil) })
		mux.HandleFunc("GET /text", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") })
	})
	srv := httptest.NewServer(serve)
	defer srv.Close()
	for path, want := range map[string]string{"/empty": "", "/text": "text/plain; charset=utf-8"} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+path, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if got := resp.Header.Get("Content-Type"); resp.StatusCode != http.StatusOK || got != want {
			t.Errorf("%s status=%d type=%q, want 200 %q", path, resp.StatusCode, got, want)
		}
	}
}

func TestCommittedResponseOwnsCompletionCode(t *testing.T) {
	logs := captureLogs(t)
	serve := mounted(t, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("GET /done", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusAccepted)
			web.Problem(w, http.StatusInternalServerError)
		})
	})
	if w := get(serve, "/done"); w.Code != http.StatusAccepted {
		t.Fatalf("committed status changed to %d", w.Code)
	}
	checkCompletion(t, logs.Bytes(), "GET", "/done", http.StatusAccepted, "", false)
}

func TestEarlyHintsDoNotCommitFinalResponse(t *testing.T) {
	server := httptest.NewTestServer(t, mounted(t, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusEarlyHints)
			panic("private")
		})
	}))
	server.Start()
	checkResponses(t, server, "GET / HTTP/1.1\r\nHost: local\r\n\r\n", wantReply{103, ""}, wantReply{500, "internal"})
}

func TestImplicitOKAfterEarlyHints(t *testing.T) {
	recorder := recordSpans(t)
	serve := mounted(t, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
			if r.URL.RawQuery == "hints" {
				w.WriteHeader(http.StatusEarlyHints)
			}
			if r.URL.RawQuery == "explicit" {
				w.Header().Set("Content-Type", "application/octet-stream")
			}
			_, _ = io.WriteString(w, "ready")
		})
	})
	if got := get(serve, "/").Header().Get("Content-Type"); got != "text/plain; charset=utf-8" {
		t.Fatalf("ordinary implicit response lost content type: %q", got)
	}
	if got := get(serve, "/?explicit").Result().Header.Get("Content-Type"); got != "application/octet-stream" {
		t.Fatalf("implicit response replaced explicit content type: %q", got)
	}
	recorder.Reset()
	logs := captureLogs(t)
	server := httptest.NewTestServer(t, serve)
	server.Start()
	checkResponses(t, server, "GET /?hints HTTP/1.1\r\nHost: local\r\n\r\n", wantReply{103, ""}, wantReply{200, ""})
	server.Close()
	checkCompletion(t, logs.Bytes(), "GET", "/{$}", 200, "", false)
	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("got %d spans", len(spans))
	}
	for _, a := range spans[0].Attributes() {
		if a.Key == "http.response.status_code" && a.Value.AsInt64() == 200 {
			return
		}
	}
	t.Fatalf("missing final 200 in span: %v", spans[0].Attributes())
}

func TestPanicAfterCommitAbortsWithoutAppendingProblem(t *testing.T) {
	for _, prefix := range []string{"", "partial"} {
		t.Run("committed"+prefix, func(t *testing.T) {
			serve := mounted(t, nil, func(mux *http.ServeMux) {
				mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
					if prefix == "" {
						w.WriteHeader(http.StatusOK)
					} else {
						_, _ = io.WriteString(w, prefix)
					}
					panic("private")
				})
			})
			w := httptest.NewRecorder()
			defer func() {
				got, ok := recover().(error)
				if !ok || !errors.Is(got, http.ErrAbortHandler) || w.Body.String() != prefix {
					t.Fatal("committed response was not safely aborted")
				}
			}()
			serve.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", http.NoBody))
		})
	}
}

type brokenReply struct{}

func (brokenReply) MarshalJSON() ([]byte, error) { return nil, errors.New("secret") }

func checkCompletion(t *testing.T, logs []byte, method, route string, status int, code string, failed bool) {
	t.Helper()
	var event struct {
		Msg         string `json:"msg"`
		Method      string `json:"method"`
		Route       string `json:"route"`
		Code        string `json:"code"`
		Status      int    `json:"status"`
		WriteFailed bool   `json:"write_failed"`
	}
	if json.Unmarshal(logs, &event) != nil || event.Msg != "http request" || event.Method != method || event.Route != route ||
		event.Status != status || event.Code != code || event.WriteFailed != failed {
		t.Fatalf("unexpected completion for %s %s: %s", method, route, logs)
	}
}

type transparentWriter struct{ http.ResponseWriter }

func (w transparentWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func TestTransparentWritersPreserveUploadAndProblemCode(t *testing.T) {
	wrap := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(transparentWriter{w}, r)
		})
	}
	mux := http.NewServeMux()
	mux.Handle("POST /{$}", wrap(wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if web.Decode(w, r, config().MaxBytes, &input{}) {
			web.OutcomeUnknown(w)
		}
	}))))
	serve, err := web.New(config().Server(), mux)
	if err != nil {
		t.Fatal(err)
	}
	logs := captureLogs(t)
	w := httptest.NewRecorder()
	serve.ServeHTTP(w, request("{}"))
	checkProblem(t, w, 500, "outcome_unknown")
	if w.Result().Header.Get("Connection") == "close" {
		t.Error("closed connection after complete upload")
	}
	checkCompletion(t, logs.Bytes(), "POST", "/{$}", 500, "outcome_unknown", false)
}

func TestMountedRequestsLogOnlySafeFields(t *testing.T) {
	serve := mounted(t, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("/lookup/{id}", func(w http.ResponseWriter, _ *http.Request) {
			web.Problem(w, http.StatusNotFound)
		})
		mux.HandleFunc("POST /example/{id}", func(w http.ResponseWriter, r *http.Request) {
			switch r.PathValue("id") {
			case "unknown":
				web.OutcomeUnknown(w)
			case "unavailable":
				web.Problem(w, 503)
			case "dependency":
				web.DependencyUnavailable(w)
			case "broken":
				w.Header().Set("Location", "/secret")
				web.JSON(w, 201, brokenReply{}, "/secret")
			default:
				w.Header().Set("X-Private", "secret")
				panic("secret")
			}
		})
	})
	logs := captureLogs(t)
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	for _, tc := range []struct {
		method, target, wantMethod, route string
		status                            int
		code                              string
	}{
		{"GET", "/livez?secret", "GET", "/livez", 200, ""},
		{"GET", "/secret?token=secret", "GET", "unmatched", 404, "not_found"},
		{"GET", "/lookup/secret", "GET", "/lookup/{id}", 404, "not_found"},
		{"GET", "/example/secret", "GET", "unmatched", 405, "method_not_allowed"},
		{"POST", "/example/secret", "POST", "/example/{id}", 500, "internal"},
		{"POST", "/example/broken", "POST", "/example/{id}", 500, "internal"},
		{"POST", "/example/unknown", "POST", "/example/{id}", 500, "outcome_unknown"},
		{"POST", "/example/unavailable", "POST", "/example/{id}", 503, "unavailable"},
		{"POST", "/example/dependency", "POST", "/example/{id}", 503, "dependency_unavailable"},
	} {
		r := httptest.NewRequest(tc.method, tc.target, strings.NewReader("secret"))
		r.Header.Set("Authorization", "secret")
		r.Header.Set("Traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
		r.Header.Set("Tracestate", "test=secret")
		w := httptest.NewRecorder()
		logs.Reset()
		serve.ServeHTTP(w, r)
		checkCompletion(t, logs.Bytes(), tc.wantMethod, tc.route, tc.status, tc.code, false)
		if tc.status != http.StatusOK {
			checkProblem(t, w, tc.status, tc.code)
		} else if w.Code != tc.status {
			t.Fatalf("got %d for liveness", w.Code)
		}
		if tc.status == 405 && w.Header().Get("Allow") != "POST" {
			t.Fatal("missing allowed method")
		}
		if w.Header().Get("Location") != "" || strings.Contains(fmt.Sprint(w.Header(), w.Body, logs.String()), "secret") {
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

func recordSpans(t *testing.T, options ...sdktrace.TracerProviderOption) *tracetest.SpanRecorder {
	t.Helper()
	mounted(t, nil, nil)
	return oteltest.RecordSpans(t, options...)
}

func TestRecordedSpansExcludeUntrustedRequestData(t *testing.T) {
	recorder := recordSpans(t, sdktrace.WithSyncer(unavailableExporter{}))
	const marker = "private-marker"
	logs := captureLogs(t)
	var server http.Server
	serve := mounted(t, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("q") != marker || r.Header.Get("Authorization") != marker || r.Host != marker {
				t.Error("observability changed the handler input")
			}
			overload := get(server.Handler, "/items/"+marker)
			checkProblem(t, overload, 503, "unavailable")
			web.JSON(w, 200, map[string]string{"email": marker}, "")
		})
	})
	server.Handler = serve
	web.ConfigureServerForTest(&server, config().Server())
	for _, tc := range []struct {
		target, method string
		status         int
	}{
		{"/" + marker, "GET", 404},
		{"/items/" + marker, marker, 405},
		{"/items/" + marker, "GET", 200},
	} {
		r := httptest.NewRequest(tc.method, tc.target+"?q="+marker, strings.NewReader(marker))
		r.Host = marker
		for _, k := range []string{"User-Agent", "Authorization", "X-Forwarded-For", "Cookie", "Idempotency-Key", "Baggage"} {
			r.Header.Set(k, marker)
		}
		w := httptest.NewRecorder()
		logStart, spanStart := len(logs.String()), len(recorder.Ended())
		server.Handler.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Errorf("got %d, want %d", w.Code, tc.status)
		}
		if tc.status == 200 && (w.Body.String() != `{"email":"private-marker"}` || w.Header().Get("Cache-Control") != "no-store") {
			t.Error("observability changed the authorized response")
		}
		if tc.status == 405 {
			spans := recorder.Ended()[spanStart:]
			if len(spans) != 1 || spans[0].Name() != "HTTP unmatched" {
				t.Fatalf("expected one unmatched span, got %v", spans)
			}
			entries := logs.String()[logStart:]
			if strings.Count(entries, "http request") != 1 || !strings.Contains(entries, spans[0].SpanContext().SpanID().String()) {
				t.Fatalf("expected one completion correlated with the rejection span, got %s", entries)
			}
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
			t.Errorf("found private marker in recorded span %q: %v", span.Name(), span.Attributes())
		}
	}
}

func TestOtelHTTPMetricsCardinalityAndErrorType(t *testing.T) {
	discardLogs(t)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithView(otelconfig.MetricViews()...),
		sdkmetric.WithReader(reader),
	)
	t.Cleanup(func() { _ = mp.Shutdown(context.WithoutCancel(t.Context())) })

	spanRecorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder))
	t.Cleanup(func() { _ = tp.Shutdown(context.WithoutCancel(t.Context())) })

	c := config()
	c.MaxConcurrent = 2
	serve := mountConfig(t, c, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("POST /items/{id}", func(w http.ResponseWriter, r *http.Request) {
			switch r.PathValue("id") {
			case "ok":
				web.JSON(w, http.StatusCreated, map[string]string{"status": "ok"}, "/items/ok")
			case "unknown":
				web.OutcomeUnknown(w)
			case "dep":
				web.DependencyUnavailable(w)
			case "mismatch":
				web.PayloadMismatch(w)
			}
		})
	}, web.WithMeterProvider(mp), web.WithTracerProvider(tp))

	for _, tc := range []struct {
		method, target string
		wantStatus     int
	}{
		{http.MethodPost, "/items/ok?token=secret-value", http.StatusCreated},
		{http.MethodPost, "/items/unknown", http.StatusInternalServerError},
		{http.MethodPost, "/items/dep", http.StatusServiceUnavailable},
		{http.MethodPost, "/items/mismatch", http.StatusUnprocessableEntity},
		{http.MethodGet, "/secret-unmatched/123", http.StatusNotFound},
		{http.MethodGet, "/livez", http.StatusOK},
		{http.MethodGet, "/readyz", http.StatusOK},
	} {
		r := httptest.NewRequest(tc.method, tc.target, http.NoBody)
		r.Host = "secret-host.example"
		w := httptest.NewRecorder()
		serve.ServeHTTP(w, r)
		if w.Code != tc.wantStatus {
			t.Fatalf("%s %s = %d, want %d", tc.method, tc.target, w.Code, tc.wantStatus)
		}
	}

	byName := oteltest.CollectMetrics(t, reader)
	durMetric, ok := byName["http.server.request.duration"]
	if !ok {
		t.Fatalf("missing http.server.request.duration metric (got %v)", byName)
	}
	hist, ok := durMetric.Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("unexpected histogram data type %T", durMetric.Data)
	}

	allowedKeys := map[attribute.Key]bool{
		"http.request.method":       true,
		"http.route":                true,
		"http.response.status_code": true,
		"error.type":                true,
	}
	seen := map[string]uint64{}
	for _, dp := range hist.DataPoints {
		for _, kv := range dp.Attributes.ToSlice() {
			if !allowedKeys[kv.Key] {
				t.Errorf("view failed to strip attribute %q=%v", kv.Key, kv.Value)
			}
			if strings.Contains(kv.Value.String(), "secret") {
				t.Errorf("secret leaked into metric attribute %q=%v", kv.Key, kv.Value)
			}
		}
		method, _ := dp.Attributes.Value("http.request.method")
		route, _ := dp.Attributes.Value("http.route")
		status, _ := dp.Attributes.Value("http.response.status_code")
		errType, _ := dp.Attributes.Value("error.type")
		key := fmt.Sprintf("%s|%s|%d|%s", method.AsString(), route.AsString(), status.AsInt64(), errType.AsString())
		seen[key] += dp.Count
	}

	for _, want := range []string{
		"POST|/items/{id}|201|",
		"POST|/items/{id}|500|outcome_unknown",
		"POST|/items/{id}|503|dependency_unavailable",
		"POST|/items/{id}|422|idempotency_payload_mismatch",
		"GET|unmatched|404|not_found",
		"GET|/livez|200|",
		"GET|/readyz|200|",
	} {
		if seen[want] != 1 {
			t.Errorf("metric point %q count = %d, want 1 (all: %v)", want, seen[want], seen)
		}
	}
	if len(spanRecorder.Ended()) != 7 {
		t.Fatalf("custom TracerProvider recorded %d spans, want 7", len(spanRecorder.Ended()))
	}
}

func TestOtelHTTPConsecutiveRecordMetricsIsolation(t *testing.T) {
	discardLogs(t)
	for _, name := range []string{"first_run", "second_run"} {
		t.Run(name, func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)
			serve := mountConfig(t, config(), nil, func(mux *http.ServeMux) {
				mux.HandleFunc("GET /ping", func(w http.ResponseWriter, _ *http.Request) {
					web.JSON(w, http.StatusOK, map[string]string{"status": "ok"}, "")
				})
			})
			w := httptest.NewRecorder()
			serve.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/ping", http.NoBody))
			if w.Code != http.StatusOK {
				t.Fatalf("%s status = %d, want 200", name, w.Code)
			}
			var count uint64
			for _, dp := range oteltest.HistogramPoints(t, oteltest.CollectMetrics(t, reader), "http.server.request.duration") {
				count += dp.Count
			}
			if count != 1 {
				t.Fatalf("%s recorded %d HTTP requests, want 1", name, count)
			}
		})
	}
}

type writeProbe struct {
	http.ResponseWriter
	calls int
	err   error
}

func (w *writeProbe) Write(body []byte) (int, error) {
	w.calls++
	n, err := w.ResponseWriter.Write(body)
	w.err = err
	return n, err
}

func TestResetDuringJSONResponse(t *testing.T) {
	recorder := recordSpans(t)
	logs := captureLogs(t)
	entered := make(chan struct{})
	c := config()
	c.TimeoutMillis = 2000
	serve := mountConfig(t, c, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("POST /items/{id}", func(w http.ResponseWriter, r *http.Request) {
			if !web.Decode(w, r, c.MaxBytes, &input{}) {
				t.Error("valid upload rejected")
				return
			}
			close(entered)
			<-r.Context().Done()
			if r.Context().Err() != context.Canceled {
				t.Error("did not observe TCP disconnect")
			}
			web.JSON(w, 201, map[string]string{"email": "hidden@example.test", "payload": strings.Repeat("x", 64<<10)}, "/items/private-location")
		})
	})
	var probe writeProbe
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		probe.ResponseWriter = w
		serve.ServeHTTP(&probe, r)
	}))
	web.ConfigureServerForTest(server.Config, c.Server())
	server.Start()
	conn, ok := connect(t, server).(*net.TCPConn)
	if !ok {
		t.Fatal("expected TCP connection")
	}
	defer conn.Close()
	if err := conn.SetLinger(0); err != nil {
		t.Fatal(err)
	}
	const body = `{"label":"private-body"}`
	send(t, conn, fmt.Sprintf("POST /items/private-path?q=private-query HTTP/1.1\r\nHost: local\r\n"+
		"Authorization: Bearer private-token\r\nIdempotency-Key: private-key\r\n"+
		"Content-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", len(body), body))
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("handler did not receive upload")
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	server.Close()
	if probe.calls != 1 || probe.err == nil {
		t.Fatalf("got %d writes, expected a single failed write", probe.calls)
	}
	checkCompletion(t, logs.Bytes(), "POST", "/items/{id}", 201, "", true)
	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].Name() != "POST /items/{id}" {
		t.Fatalf("missing span for interrupted request: %v", spans)
	}
	span := spans[0]
	observed := fmt.Sprint(logs.String(), span.Name(), span.Attributes(), span.Status(), span.Events())
	for _, private := range []string{"private-", "hidden@example.test", "127.0.0.1", "write tcp", "broken pipe", "connection reset"} {
		if strings.Contains(observed, private) {
			t.Errorf("private data %q in telemetry after disconnect: %s", private, observed)
		}
	}
}

func TestUploadAfterAccessCheck(t *testing.T) {
	const delay = 250 * time.Millisecond
	for _, tc := range []struct {
		name            string
		headers, access time.Duration
		body            string
		status          int
		code            string
		operations      int
	}{
		{"headers", delay, 0, "{}", 201, "", 1},
		{"access", 0, delay, "{}", 201, "", 1},
		{"both", delay, delay, "{}", 201, "", 1},
		{"incomplete", 0, 0, "{", 408, "request_timeout", 0},
		{"incomplete after access", delay, delay, "{", 408, "request_timeout", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := config()
			c.TimeoutMillis = 400
			entered, release := make(chan struct{}), make(chan struct{})
			releaseOnce := sync.OnceFunc(func() { close(release) })
			var operations atomic.Int32
			server := httptest.NewTestServer(t, mountConfig(t, c, nil, func(mux *http.ServeMux) {
				mux.HandleFunc("POST /{$}", func(w http.ResponseWriter, r *http.Request) {
					close(entered)
					select {
					case <-release:
					case <-r.Context().Done():
						t.Error("context expired during access check")
						return
					}
					deadline, ok := r.Context().Deadline()
					if !ok || r.Context().Err() != nil {
						t.Error("missing or expired deadline before reading")
					}
					t.Logf("remaining before read: %s", time.Until(deadline))
					if web.Decode(w, r, c.MaxBytes, &input{}) {
						operations.Add(1)
						w.WriteHeader(http.StatusCreated)
					}
				})
			}))
			web.ConfigureServerForTest(server.Config, c.Server())
			server.Start()
			t.Cleanup(releaseOnce)
			conn := connect(t, server)
			defer conn.Close()
			send(t, conn, "POST / HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\nContent-Length: 2\r\n")
			time.Sleep(tc.headers)
			send(t, conn, "\r\n")
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("handler did not start")
			}
			send(t, conn, tc.body)
			time.Sleep(tc.access)
			releaseOnce()
			checkReply(t, bufio.NewReader(conn), tc.status, tc.code)
			if got := operations.Load(); int(got) != tc.operations {
				t.Fatalf("operations = %d, want %d", got, tc.operations)
			}
		})
	}
}

func TestParentReadDeadline(t *testing.T) {
	c := config()
	c.TimeoutMillis = 2000
	api := mountConfig(t, c, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("POST /{$}", func(w http.ResponseWriter, r *http.Request) {
			if web.Decode(w, r, c.MaxBytes, &input{}) {
				t.Error("accepted incomplete upload")
			}
		})
	}, web.WithNoStore())
	server := httptest.NewTestServer(t, api)
	web.ConfigureServerForTest(server.Config, c.Server())
	serve := server.Config.Handler
	server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 150*time.Millisecond)
		defer cancel()
		serve.ServeHTTP(w, r.WithContext(ctx))
	})
	server.Start()
	h := checkResponses(t, server, "POST / HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{", wantReply{408, "request_timeout"})
	if got := h.Values("Cache-Control"); !slices.Equal(got, []string{"no-store"}) {
		t.Fatalf("upload timeout: Cache-Control = %q, want no-store", got)
	}
}

func TestSlowUploadStopsBeforeWriteDeadline(t *testing.T) {
	serve := mounted(t, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("POST /{$}", func(w http.ResponseWriter, r *http.Request) {
			if web.Decode(w, r, config().MaxBytes, &input{}) {
				<-r.Context().Done()
			}
		})
	})
	server := httptest.NewTestServer(t, serve)
	web.ConfigureServerForTest(server.Config, config().Server())
	if server.Config.ReadHeaderTimeout <= 0 || server.Config.ReadTimeout <= 0 || server.Config.WriteTimeout <= server.Config.ReadTimeout ||
		server.Config.IdleTimeout <= 0 || server.Config.IdleTimeout > time.Minute {
		t.Fatal("expected a bounded idle interval and time to write after a stalled upload")
	}
	handler := server.Config.Handler
	server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(struct{ http.ResponseWriter }{w}, r)
	})
	server.Start()
	request := "POST / HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{"
	if got := checkResponses(t, server, request, wantReply{408, "request_timeout"}).Values("Cache-Control"); len(got) != 0 {
		t.Errorf("unexpected Cache-Control on upload timeout: %q", got)
	}
	checkResponses(t, server, request+"}", wantReply{500, "internal"})
}

func TestAllowAndMethodNotAllowedContracts(t *testing.T) {
	serve := mounted(t, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, r.PathValue("id"))
		})
		mux.HandleFunc("PATCH /items/{id}", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Allow", "GET")
			if r.PathValue("id") == "custom" {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Content-Type-Options", "nosniff")
				w.WriteHeader(http.StatusMethodNotAllowed)
				_, _ = io.WriteString(w, `{"reason":"locked"}`)
				return
			}
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusMethodNotAllowed)
			_, _ = io.WriteString(w, "handler rejection")
		})
	})

	rejected := httptest.NewRecorder()
	serve.ServeHTTP(rejected, httptest.NewRequest(http.MethodDelete, "/items/42", http.NoBody))
	checkProblem(t, rejected, 405, "method_not_allowed")
	checkAllow(t, rejected.Header(), "GET", "HEAD", "PATCH")
	custom := httptest.NewRecorder()
	serve.ServeHTTP(custom, httptest.NewRequest(http.MethodPatch, "/items/custom", http.NoBody))
	if custom.Code != http.StatusMethodNotAllowed || custom.Body.String() != `{"reason":"locked"}` {
		t.Fatalf("custom rejection replaced: %d %q", custom.Code, custom.Body)
	}
	checkProblem(t, get(serve, "/items/42/extra"), 404, "not_found")
	if w := get(serve, "/items/42"); w.Code != 200 || w.Body.String() != "42" {
		t.Errorf("GET returned %d %q", w.Code, w.Body)
	}

	server := httptest.NewTestServer(t, serve)
	web.ConfigureServerForTest(server.Config, config().Server())
	server.Start()
	for _, tc := range []struct {
		method, body string
		allow        []string
	}{
		{"DELETE", rejected.Body.String(), []string{"GET", "HEAD", "PATCH"}},
		{"PATCH", "handler rejection", []string{"GET"}},
	} {
		req, err := http.NewRequestWithContext(t.Context(), tc.method, server.URL+"/items/42", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		res, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != http.StatusMethodNotAllowed || string(body) != tc.body {
			t.Fatalf("%s returned %d %q (%v)", tc.method, res.StatusCode, body, err)
		}
		if tc.method == "DELETE" && res.Header.Get("Content-Type") != "application/problem+json" {
			t.Errorf("unexpected problem content type %q", res.Header.Get("Content-Type"))
		}
		checkAllow(t, res.Header, tc.allow...)
		if got := res.Header.Values("Cache-Control"); len(got) != 0 {
			t.Errorf("unexpected Cache-Control on 405: %q", got)
		}
	}
}

func checkAllow(t *testing.T, header http.Header, want ...string) {
	t.Helper()
	got := strings.Split(strings.Join(header.Values("Allow"), ","), ",")
	for i := range got {
		got[i] = strings.TrimSpace(got[i])
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("Allow = %q, want %q", got, want)
	}
}

func TestRejectedUploadReleasesConnection(t *testing.T) {
	c := config()
	c.TimeoutMillis = 2000
	var watchAddr atomic.Pointer[string]
	closed := make(chan struct{})
	server := httptest.NewTestServer(t, mountConfig(t, c, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("POST /protected", func(w http.ResponseWriter, r *http.Request) {
			switch r.Header.Get("Authorization") {
			case "":
				w.Header().Set("WWW-Authenticate", "Bearer")
				web.Problem(w, http.StatusUnauthorized)
			case "Bearer denied":
				web.Problem(w, http.StatusForbidden)
			case "Bearer unavailable":
				web.DependencyUnavailable(w)
			default:
				web.Problem(w, http.StatusBadRequest)
			}
		})
	}))
	web.ConfigureServerForTest(server.Config, c.Server())
	server.Config.ConnState = func(conn net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			if target := watchAddr.Load(); target != nil && conn.RemoteAddr().String() == *target && watchAddr.CompareAndSwap(target, nil) {
				close(closed)
			}
		}
	}
	server.Start()

	for path, framing := range map[string]string{"livez": "Content-Length: 2", "readyz": "Transfer-Encoding: chunked"} {
		checkResponses(t, server, "GET /"+path+" HTTP/1.1\r\nHost: local\r\n"+framing+"\r\n\r\n", wantReply{http.StatusOK, ""})
	}
	for _, framing := range []string{"Content-Length: 2", "Transfer-Encoding: chunked"} {
		start := "POST /protected HTTP/1.1\r\nHost: local\r\n" + framing + "\r\n"
		checkResponses(t, server, start+"\r\n", wantReply{http.StatusUnauthorized, "unauthorized"})
		checkResponses(t, server, start+"Authorization: Bearer denied\r\n\r\n", wantReply{http.StatusForbidden, "forbidden"})
		checkResponses(t, server, start+"Authorization: Bearer unavailable\r\n\r\n", wantReply{http.StatusServiceUnavailable, "dependency_unavailable"})
		checkResponses(t, server, start+"Authorization: Bearer allowed\r\n\r\n", wantReply{http.StatusBadRequest, "invalid_request"})
	}

	conn := connect(t, server)
	defer conn.Close()
	addr := conn.LocalAddr().String()
	watchAddr.Store(&addr)
	send(t, conn, "POST /protected HTTP/1.1\r\nHost: local\r\nAuthorization: Bearer denied\r\nContent-Length: 1\r\n\r\n")
	checkReply(t, bufio.NewReader(conn), http.StatusForbidden, "forbidden")
	select {
	case <-closed:
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("server kept reading the rejected body after replying")
	}
}

func TestImplicitResponseBeforeUpload(t *testing.T) {
	c := config()
	c.TimeoutMillis = 2000
	server := httptest.NewTestServer(t, mountConfig(t, c, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("POST /{$}", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "ready")
		})
	}))
	web.ConfigureServerForTest(server.Config, c.Server())
	server.Start()
	conn := connect(t, server)
	defer conn.Close()
	send(t, conn, "POST / HTTP/1.1\r\nHost: local\r\nContent-Length: 2\r\n\r\n")
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK || !resp.Close || resp.Header.Get("Content-Type") != "text/plain; charset=utf-8" || string(body) != "ready" {
		t.Fatalf("unexpected implicit reply: %s %v %q %v", resp.Status, resp.Header, body, err)
	}
}

func TestRejectionAfterUploadKeepsConnection(t *testing.T) {
	server := httptest.NewTestServer(t, mounted(t, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("POST /{$}", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusEarlyHints)
			if web.Decode(w, r, config().MaxBytes, &input{}) {
				web.Problem(w, http.StatusForbidden)
			}
		})
	}))
	web.ConfigureServerForTest(server.Config, config().Server())
	server.Start()
	conn := connect(t, server)
	defer conn.Close()
	reader := bufio.NewReader(conn)
	const start = "POST / HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n"
	send(t, conn, start+"{}")
	checkReply(t, reader, 103, "")
	checkReply(t, reader, 403, "forbidden")
	send(t, conn, start+"{{")
	checkReply(t, reader, 103, "")
	checkReply(t, reader, 400, "invalid_request")
	send(t, conn, "POST / HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\n\r\n")
	checkReply(t, reader, 103, "")
	checkReply(t, reader, 403, "forbidden")
	send(t, conn, "GET /livez HTTP/1.1\r\nHost: local\r\n\r\n")
	checkReply(t, reader, 200, "")
}

type wantReply struct {
	status int
	code   string
}

func checkResponses(t *testing.T, server *httptest.Server, request string, want ...wantReply) http.Header {
	t.Helper()
	conn := connect(t, server)
	defer conn.Close()
	send(t, conn, request)
	reader := bufio.NewReader(conn)
	var h http.Header
	for _, w := range want {
		h = checkReply(t, reader, w.status, w.code)
	}
	return h
}

func connect(t *testing.T, server *httptest.Server) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", server.Listener.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
		conn.Close()
		t.Fatal(err)
	}
	return conn
}

func send(t *testing.T, conn net.Conn, request string) {
	t.Helper()
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatal(err)
	}
}

func checkReply(t *testing.T, reader *bufio.Reader, status int, code string) http.Header {
	t.Helper()
	resp, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("incomplete response for %d: %s (%v)", status, body, err)
	}
	if resp.StatusCode != status {
		t.Fatalf("got %s, expected %d", resp.Status, status)
	}
	if status == 401 && resp.Header.Get("WWW-Authenticate") != "Bearer" {
		t.Fatal("missing challenge")
	}
	if status >= 400 {
		checkProblemParts(t, resp.StatusCode, resp.Header, body, status, code)
	}
	return resp.Header
}

func TestHTTPTraceparentPropagationBoundaries(t *testing.T) {
	recorder := recordSpans(t)
	discardLogs(t)

	var (
		gotSC      trace.SpanContext
		gotBaggage string
	)
	serve := mounted(t, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("GET /trace", func(w http.ResponseWriter, r *http.Request) {
			gotSC = trace.SpanContextFromContext(r.Context())
			gotBaggage = baggage.FromContext(r.Context()).String()
			w.WriteHeader(http.StatusNoContent)
		})
	})
	configured := http.Server{Handler: serve}
	web.ConfigureServerForTest(&configured, config().Server())

	const incomingTrace = "4bf92f3577b34da6a3ce929d0e0e4736"
	newReq := func() *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/trace", http.NoBody)
		r.Header.Set("Traceparent", "00-"+incomingTrace+"-00f067aa0ba902b7-01")
		r.Header.Set("Tracestate", "vendor=secret")
		r.Header.Set("Baggage", "k=secret")
		return r
	}

	w := httptest.NewRecorder()
	configured.Handler.ServeHTTP(w, newReq())
	if !gotSC.IsValid() || gotSC.TraceID().String() == incomingTrace || gotSC.TraceState().Len() != 0 || gotBaggage != "" {
		t.Fatalf("configureServer trusted incoming trace headers: sc=%+v baggage=%q", gotSC, gotBaggage)
	}
	if tp := w.Header().Get("Traceparent"); !strings.HasPrefix(tp, "00-"+gotSC.TraceID().String()+"-") ||
		len(w.Header().Values("Tracestate")) != 0 || len(w.Header().Values("Baggage")) != 0 {
		t.Fatalf("configureServer response headers = %v", w.Header())
	}

	recorder.Reset()
	w = httptest.NewRecorder()
	serve.ServeHTTP(w, newReq())
	if gotSC.TraceID().String() != incomingTrace || gotSC.TraceState().Len() != 0 || gotBaggage != "" ||
		!strings.HasPrefix(w.Header().Get("Traceparent"), "00-"+incomingTrace+"-") || len(recorder.Ended()) != 1 {
		t.Fatalf("mounted traceparent propagation: sc=%+v baggage=%q header=%q spans=%d", gotSC, gotBaggage, w.Header().Get("Traceparent"), len(recorder.Ended()))
	}

	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(noop.NewTracerProvider())
	t.Cleanup(func() { otel.SetTracerProvider(prev) })
	w = httptest.NewRecorder()
	serve.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/trace", http.NoBody))
	if vals := w.Header().Values("Traceparent"); len(vals) != 0 {
		t.Fatalf("emitted traceparent without valid span: %v", vals)
	}
}

func TestErrorHeaderBoundaries(t *testing.T) {
	recorder := recordSpans(t)
	discardLogs(t)
	c := config()
	c.TimeoutMillis = 200
	serve := mountConfig(t, c, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("POST /panic", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X-Private", "secret")
			w.Header().Set("Location", "/secret")
			w.Header().Set("Allow", "GET")
			w.Header().Set("WWW-Authenticate", "Bearer")
			panic("secret")
		})
		mux.HandleFunc("POST /problem", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", "/secret")
			w.Header().Set("Allow", "GET")
			w.Header().Set("WWW-Authenticate", "Bearer")
			web.Problem(w, http.StatusForbidden)
		})
		mux.HandleFunc("POST /bad-request", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Allow", "GET")
			w.Header().Set("WWW-Authenticate", "Bearer")
			web.Problem(w, http.StatusBadRequest)
		})
		mux.HandleFunc("POST /marshal", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X-Private", "secret")
			w.Header().Set("WWW-Authenticate", "Bearer")
			web.JSON(w, http.StatusCreated, brokenReply{}, "/secret")
		})
		mux.HandleFunc("POST /timeout", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Private", "secret")
			w.Header().Set("Location", "/secret")
			w.Header().Set("WWW-Authenticate", "Bearer")
			_ = web.Decode(w, r, c.MaxBytes, &input{})
		})
	})

	for _, tc := range []struct {
		path   string
		status int
		code   string
	}{
		{"/panic", http.StatusInternalServerError, "internal"},
		{"/problem", http.StatusForbidden, "forbidden"},
		{"/bad-request", http.StatusBadRequest, "invalid_request"},
		{"/marshal", http.StatusInternalServerError, "internal"},
	} {
		recorder.Reset()
		w := httptest.NewRecorder()
		serve.ServeHTTP(w, httptest.NewRequest(http.MethodPost, tc.path, http.NoBody))
		checkProblem(t, w, tc.status, tc.code)
		h := w.Result().Header
		if h.Get("Traceparent") == "" {
			t.Errorf("%s dropped Traceparent on %d", tc.path, tc.status)
		}
		for _, forbidden := range []string{"X-Private", "Location", "Allow", "WWW-Authenticate"} {
			if h.Get(forbidden) != "" {
				t.Errorf("%s leaked header %s=%q on %d", tc.path, forbidden, h.Get(forbidden), tc.status)
			}
		}
	}

	server := httptest.NewTestServer(t, serve)
	web.ConfigureServerForTest(server.Config, c.Server())
	server.Start()
	h := checkResponses(t, server, "POST /timeout HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{", wantReply{http.StatusRequestTimeout, "request_timeout"})
	if h.Get("Traceparent") == "" {
		t.Error("408 upload timeout dropped Traceparent")
	}
	for _, forbidden := range []string{"X-Private", "Location", "Allow", "WWW-Authenticate"} {
		if h.Get(forbidden) != "" {
			t.Errorf("408 leaked header %s=%q", forbidden, h.Get(forbidden))
		}
	}
}

func writeProtectedCertPair(t *testing.T, dir, name string, notBefore, notAfter time.Time, eku []x509.ExtKeyUsage) web.TLS {
	t.Helper()
	files, _ := web.WriteTestCertPairForTest(t, dir, name, notBefore, notAfter, eku)
	return files
}

func TestNewProtectedTrustAndHealthProbeBoundaries(t *testing.T) {
	discardLogs(t)
	dir := t.TempDir()
	now := time.Now()
	validFiles := writeProtectedCertPair(t, dir, "valid", now.Add(-time.Hour), now.Add(time.Hour), []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	oversize := writeProtectedCertPair(t, dir, "oversize", now.Add(-time.Hour), now.Add(time.Hour), []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	if err := os.Truncate(oversize.KeyFile, (4<<20)+1); err != nil {
		t.Fatal(err)
	}
	clientOnlyFiles := writeProtectedCertPair(t, dir, "client_only", now.Add(-time.Hour), now.Add(time.Hour), []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	expiredFiles := writeProtectedCertPair(t, dir, "expired", now.Add(-2*time.Hour), now.Add(-time.Minute), []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	futureFiles := writeProtectedCertPair(t, dir, "future", now.Add(time.Hour), now.Add(2*time.Hour), []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})

	httpsCfg := local.Server{
		ListenOn:           "127.0.0.1:8443",
		TimeoutMillis:      1000,
		ShutdownWaitMillis: 5000,
		MaxBytes:           4096,
		MaxConcurrent:      2,
	}
	var authCalls atomic.Int32
	authMW := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			authCalls.Add(1)
			if r.Header.Get("Authorization") == "Bearer ok" {
				next.ServeHTTP(w, r.WithContext(r.Context()))
				return
			}
			web.Problem(w, http.StatusUnauthorized)
		})
	}
	authReady := func(context.Context) bool { return true }

	for _, tc := range []struct {
		name  string
		files web.TLS
	}{
		{"missing_server_auth_eku", clientOnlyFiles},
		{"oversize_key", oversize},
		{"expired_cert", expiredFiles},
		{"not_yet_valid_cert", futureFiles},
		{"dir_as_cert", web.TLS{CertFile: dir, KeyFile: validFiles.KeyFile}},
		{"dir_as_key", web.TLS{CertFile: validFiles.CertFile, KeyFile: dir}},
	} {
		t.Run("trust/"+tc.name, func(t *testing.T) {
			if _, err := web.NewWithAuth(t.Context(), httpsCfg, http.NewServeMux(), authMW, authReady, web.WithTLS(tc.files)); !errors.Is(err, web.ErrTrust) {
				t.Fatalf("NewWithAuth(%s) = %v, want ErrTrust", tc.name, err)
			}
		})
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, r *http.Request) {
		web.JSON(w, http.StatusOK, map[string]string{"id": r.PathValue("id")}, "")
	})
	logs := captureLogs(t)
	srv, err := web.NewWithAuth(t.Context(), httpsCfg, mux, authMW, authReady, web.WithTLS(validFiles))
	if err != nil {
		t.Fatalf("New(valid) = %v", err)
	}

	for _, tc := range []struct {
		method string
		target string
	}{
		{http.MethodGet, "/a/../livez"},
		{http.MethodGet, "//livez"},
		{http.MethodGet, "/%6civez"},
		{http.MethodGet, "/livez/"},
		{http.MethodPost, "/livez"},
		{http.MethodHead, "/livez"},
		{http.MethodGet, "/a/../readyz"},
		{http.MethodGet, "//readyz"},
		{http.MethodGet, "/%72eadyz"},
	} {
		t.Run("probe_bypass/"+tc.method+"_"+tc.target, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, "https://example.test"+tc.target, http.NoBody)
			before := authCalls.Load()
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			if w.Code != http.StatusUnauthorized || authCalls.Load() != before+1 {
				t.Fatalf("%s %s bypassed auth: status=%d authCalls=%d", tc.method, tc.target, w.Code, authCalls.Load()-before)
			}
		})
	}

	for _, path := range []string{"/livez", "/readyz"} {
		req := httptest.NewRequest(http.MethodGet, "https://example.test"+path, http.NoBody)
		before := authCalls.Load()
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		if w.Code != http.StatusOK || authCalls.Load() != before {
			t.Fatalf("GET %s failed health probe: status=%d authCalls=%d", path, w.Code, authCalls.Load()-before)
		}
	}

	logs.Reset()
	authed := httptest.NewRequest(http.MethodGet, "https://example.test/items/42", http.NoBody)
	authed.Header.Set("Authorization", "Bearer ok")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authed)
	if w.Code != http.StatusOK {
		t.Fatalf("authenticated GET /items/42 = %d, want 200", w.Code)
	}
	checkCompletion(t, logs.Bytes(), http.MethodGet, "/items/{id}", http.StatusOK, "", false)
}

type flushErrWriter struct {
	http.ResponseWriter
	err error
}

func (w *flushErrWriter) FlushError() error { return w.err }

func TestResponseControllerFlush(t *testing.T) {
	_ = recordSpans(t)
	logs := captureLogs(t)

	var flushErr atomic.Pointer[error]
	storeErr := func(err error) {
		flushErr.Store(&err)
	}
	loadErr := func(t *testing.T) error {
		t.Helper()
		ptr := flushErr.Load()
		if ptr == nil {
			t.Fatal("flush was not recorded")
		}
		return *ptr
	}
	serve := mountConfig(t, config(), nil, func(mux *http.ServeMux) {
		mux.HandleFunc("GET /implicit", func(w http.ResponseWriter, _ *http.Request) {
			storeErr(http.NewResponseController(w).Flush())
		})
		mux.HandleFunc("GET /accepted", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, "chunk")
			storeErr(http.NewResponseController(w).Flush())
		})
		mux.HandleFunc("GET /unsupported", func(w http.ResponseWriter, _ *http.Request) {
			err := http.NewResponseController(w).Flush()
			storeErr(err)
			w.WriteHeader(http.StatusCreated)
		})
	}, web.WithNoStore())

	t.Run("implicit_ok_sets_final_headers", func(t *testing.T) {
		flushErr.Store(nil)
		logs.Reset()
		w := httptest.NewRecorder()
		serve.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/implicit", http.NoBody))
		if got := loadErr(t); got != nil {
			t.Fatalf("Flush() = %v, want nil", got)
		}
		if !w.Flushed || w.Code != http.StatusOK {
			t.Fatalf("Flushed=%v Code=%d, want true and 200", w.Flushed, w.Code)
		}
		headers := w.Result().Header
		if got := headers.Get("Traceparent"); got == "" {
			t.Fatal("Flush() before WriteHeader dropped Traceparent")
		}
		if got := headers.Get("Cache-Control"); got != "no-store" {
			t.Fatalf("Cache-Control = %q, want no-store", got)
		}
		checkCompletion(t, logs.Bytes(), http.MethodGet, "/implicit", http.StatusOK, "", false)
	})

	t.Run("preserves_explicit_status", func(t *testing.T) {
		flushErr.Store(nil)
		logs.Reset()
		w := httptest.NewRecorder()
		serve.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/accepted", http.NoBody))
		if got := loadErr(t); got != nil {
			t.Fatalf("Flush() = %v, want nil", got)
		}
		if !w.Flushed || w.Code != http.StatusAccepted || w.Body.String() != "chunk" {
			t.Fatalf("Flushed=%v Code=%d Body=%q", w.Flushed, w.Code, w.Body.String())
		}
		if w.Header().Get("Traceparent") == "" || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("missing final headers: %v", w.Header())
		}
		checkCompletion(t, logs.Bytes(), http.MethodGet, "/accepted", http.StatusAccepted, "", false)
	})

	t.Run("propagates_flush_error_and_marks_write_failed", func(t *testing.T) {
		flushErr.Store(nil)
		logs.Reset()
		boom := errors.New("flush broken pipe")
		rec := httptest.NewRecorder()
		serve.ServeHTTP(&flushErrWriter{ResponseWriter: rec, err: boom}, httptest.NewRequest(http.MethodGet, "/implicit", http.NoBody))
		if got := loadErr(t); !errors.Is(got, boom) {
			t.Fatalf("Flush() = %v, want %v", got, boom)
		}
		checkCompletion(t, logs.Bytes(), http.MethodGet, "/implicit", http.StatusOK, "", true)
	})

	t.Run("unsupported_writer_does_not_commit", func(t *testing.T) {
		flushErr.Store(nil)
		logs.Reset()
		rec := httptest.NewRecorder()
		serve.ServeHTTP(struct{ http.ResponseWriter }{rec}, httptest.NewRequest(http.MethodGet, "/unsupported", http.NoBody))
		if got := loadErr(t); !errors.Is(got, http.ErrNotSupported) {
			t.Fatalf("Flush() = %v, want ErrNotSupported", got)
		}
		if rec.Code != http.StatusCreated {
			t.Fatalf("Code = %d, want 201 after unsupported flush", rec.Code)
		}
		checkCompletion(t, logs.Bytes(), http.MethodGet, "/unsupported", http.StatusCreated, "", false)
	})

	t.Run("streams_flushed_chunk_over_tcp", func(t *testing.T) {
		releaseStream := make(chan struct{})
		releaseOnce := sync.OnceFunc(func() { close(releaseStream) })
		flushedChunk := make(chan struct{})
		var streamFlushErr atomic.Pointer[error]

		c := config()
		c.TimeoutMillis = 2000
		streamServe := mountConfig(t, c, nil, func(mux *http.ServeMux) {
			mux.HandleFunc("GET /stream", func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, "first\n")
				err := http.NewResponseController(w).Flush()
				streamFlushErr.Store(&err)
				close(flushedChunk)
				select {
				case <-releaseStream:
				case <-r.Context().Done():
				}
			})
		}, web.WithNoStore())
		server := httptest.NewTestServer(t, streamServe)
		web.ConfigureServerForTest(server.Config, c.Server())
		server.Start()
		t.Cleanup(releaseOnce)

		reqCtx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, server.URL+"/stream", http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()

		select {
		case <-flushedChunk:
		case <-time.After(time.Second):
			t.Fatal("handler did not flush chunk")
		}
		gotPtr := streamFlushErr.Load()
		if gotPtr == nil || *gotPtr != nil {
			t.Fatalf("TCP Flush() = %v, want nil", gotPtr)
		}
		line, err := bufio.NewReader(resp.Body).ReadString('\n')
		if err != nil || line != "first\n" {
			t.Fatalf("streamed chunk = %q (%v), want %q", line, err, "first\n")
		}
		if resp.Header.Get("Traceparent") == "" || resp.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("streamed response headers = %v", resp.Header)
		}
		releaseOnce()
	})
}

func TestCloseUnread(t *testing.T) {
	for _, tc := range []struct {
		name          string
		protoMajor    int
		contentLength int64
		wantClose     bool
	}{
		{"http1_known_body", 1, 16, true},
		{"http1_chunked_body", 1, -1, true},
		{"http1_empty_body", 1, 0, false},
		{"http2_known_body", 2, 16, false},
		{"http2_unknown_body", 2, -1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/", http.NoBody)
			r.ProtoMajor = tc.protoMajor
			r.ContentLength = tc.contentLength
			w := httptest.NewRecorder()
			web.CloseUnread(w, r)
			got := w.Header().Get("Connection")
			if tc.wantClose && got != "close" {
				t.Fatalf("Connection = %q, want close", got)
			}
			if !tc.wantClose && got != "" {
				t.Fatalf("Connection = %q, want empty", got)
			}
		})
	}
}
