package web_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/logx/logtest"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/internal/platform/web"
)

func TestAccessInHTTPCompletion(t *testing.T) {
	const marker = "private-marker"
	recorder := recordSpans(t)
	wrap := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			web.ObserveAccess(w, "user", "allowed")
			ctx := logx.ContextWithFields(r.Context(), logx.Field("account", marker))
			next(transparentWriter{w}, r.WithContext(ctx))
			web.ObserveAccess(w, "service", "peer_denied")
		}
	}
	for _, tc := range []struct {
		kind, reason string
		status       int
		code         string
	}{
		{"unknown", "missing_caller", 401, "unauthorized"},
		{"service", "caller_kind_denied", 403, "forbidden"},
		{"delegated", "peer_denied", 403, "forbidden"},
		{"delegated", "delegation_denied", 403, "forbidden"},
		{"user", "action_denied", 403, "forbidden"},
		{"user", "resource_denied", 404, "not_found"},
		{"user", "replay_denied", 403, "forbidden"},
		{"user", "source_unavailable", 503, "dependency_unavailable"},
		{"user", "source_timeout", 504, "timeout"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			routes := rest.WithMiddlewares([]rest.Middleware{wrap}, rest.Route{Method: "POST", Path: "/items/:id", Handler: func(w http.ResponseWriter, r *http.Request) {
				web.ObserveAccess(w, tc.kind, tc.reason)
				if tc.status == 503 {
					web.DependencyUnavailable(w)
				} else {
					web.Problem(w, tc.status)
				}
			}})
			serve := mounted(t, nil, routes...)
			logs := logtest.NewCollector(t)
			recorder.Reset()
			r := httptest.NewRequest(http.MethodPost, "/items/"+marker, strings.NewReader(marker+"@example.test"))
			r.Header.Set("Authorization", "Bearer "+marker)
			r.Header.Set("Idempotency-Key", marker)
			w := httptest.NewRecorder()
			serve(w, r)
			checkProblem(t, w, tc.status, tc.code)
			checkCompletion(t, logs.Bytes(), "POST", "/items/:id", tc.status, tc.code, false)
			checkAccessFields(t, logs.Bytes(), tc.kind, tc.reason)
			public := fmt.Sprint(w.Result().Header, w.Body)
			if strings.Contains(public, tc.reason) || strings.Contains(public+logs.String(), marker) {
				t.Fatal("exposed private data")
			}
			spans := recorder.Ended()
			if len(spans) != 1 || strings.Contains(fmt.Sprint(spans[0].Name(), spans[0].Attributes(), spans[0].Status(), spans[0].Events()), marker) {
				t.Fatal("missing or unsafe request span")
			}
		})
	}
}

func TestAccessDropsUnrecognizedValues(t *testing.T) {
	const marker = "private-marker"
	for _, tc := range []struct {
		kind, reason, wantKind, wantReason string
	}{
		{marker, "action_denied", "unknown", "action_denied"},
		{"user", marker, "", ""},
	} {
		serve := mounted(t, nil, rest.Route{Method: "GET", Path: "/", Handler: func(w http.ResponseWriter, r *http.Request) {
			web.ObserveAccess(w, "user", "allowed")
			web.ObserveAccess(w, tc.kind, tc.reason)
			web.Problem(w, 403)
		}})
		logs := logtest.NewCollector(t)
		checkProblem(t, get(serve, "/"), 403, "forbidden")
		checkAccessFields(t, logs.Bytes(), tc.wantKind, tc.wantReason)
		if strings.Contains(logs.String(), marker) {
			t.Fatal("logged an unrecognized access value")
		}
	}
}

func TestAccessWithCompletionLoggingDisabled(t *testing.T) {
	for _, tc := range []struct {
		reason          string
		status, effects int
	}{
		{"action_denied", 403, 0},
		{"allowed", 201, 1},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			effects := 0
			serve := mounted(t, nil, rest.Route{Method: "POST", Path: "/", Handler: func(w http.ResponseWriter, r *http.Request) {
				web.ObserveAccess(w, "user", tc.reason)
				if tc.reason == "action_denied" {
					web.Problem(w, 403)
					return
				}
				effects++
				web.JSON(w, 201, map[string]int{"id": 1}, "/items/1")
			}})
			logs := logtest.NewCollector(t)
			send := func() *httptest.ResponseRecorder {
				w := httptest.NewRecorder()
				effects = 0
				serve(w, httptest.NewRequest(http.MethodPost, "/", http.NoBody))
				if w.Code != tc.status || effects != tc.effects {
					t.Fatalf("got status %d and %d effects", w.Code, effects)
				}
				return w
			}
			enabled := send()
			checkAccessFields(t, logs.Bytes(), "user", tc.reason)
			logs.Reset()
			defer logx.SetLevel(logx.InfoLevel)
			logx.SetLevel(logx.ErrorLevel)
			disabled := send()
			if len(logs.Bytes()) != 0 {
				t.Fatal("completion still logged")
			}
			before, after := enabled.Result().Header, disabled.Result().Header
			before.Del("Traceparent")
			after.Del("Traceparent")
			if disabled.Body.String() != enabled.Body.String() || !reflect.DeepEqual(before, after) {
				t.Fatal("response changed while logging disabled")
			}
		})
	}
}

func checkAccessFields(t *testing.T, logs []byte, kind, reason string) {
	t.Helper()
	var event map[string]any
	if err := json.Unmarshal(logs, &event); err != nil {
		t.Fatal(err)
	}
	if reason == "" {
		for _, field := range []string{"caller_kind", "access_reason"} {
			if _, present := event[field]; present {
				t.Fatalf("unexpected %s on an unrecognized access decision", field)
			}
		}
		return
	}
	if event["caller_kind"] != kind || event["access_reason"] != reason {
		t.Errorf("expected kind %q reason %q in final log", kind, reason)
	}
}

func TestOperationAndDegradedInHTTPCompletion(t *testing.T) {
	const ref = "0123456789abcdef"
	const marker = "private-marker-1"
	recorder := recordSpans(t)
	serve := mounted(t, nil, rest.Route{Method: "POST", Path: "/items", Handler: func(w http.ResponseWriter, r *http.Request) {
		web.ObserveOperation(w, ref, "")
		web.ObserveOperation(w, "", "replayed")
		web.ObserveDegraded(w, "catalog_missing")
		web.JSON(w, http.StatusCreated, map[string]int{"id": 1}, "/items/1")
		web.ObserveOperation(w, "fedcba9876543210", "created")
		web.ObserveDegraded(w, "stale_read")
	}})
	logs := logtest.NewCollector(t)
	w := httptest.NewRecorder()
	serve(w, httptest.NewRequest(http.MethodPost, "/items", http.NoBody))
	if w.Code != http.StatusCreated {
		t.Fatalf("status = %d", w.Code)
	}
	var event map[string]any
	if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
		t.Fatal(err)
	}
	if event["op_ref"] != ref || event["op_outcome"] != "replayed" || event["degraded"] != "catalog_missing" {
		t.Fatalf("unexpected completion fields: %v", event)
	}
	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want 1", len(spans))
	}
	attrs := make(map[string]string, len(spans[0].Attributes()))
	for _, kv := range spans[0].Attributes() {
		attrs[string(kv.Key)] = kv.Value.AsString()
	}
	if attrs["operation.ref"] != ref || attrs["operation.outcome"] != "replayed" || attrs["http.response.degraded"] != "catalog_missing" {
		t.Fatalf("unexpected span attributes: %v", attrs)
	}

	recorder.Reset()
	logs.Reset()
	serveInvalid := mounted(t, nil, rest.Route{Method: "POST", Path: "/items", Handler: func(w http.ResponseWriter, r *http.Request) {
		web.ObserveOperation(w, ref, "created")
		web.ObserveOperation(w, marker, marker)
		web.ObserveDegraded(w, "catalog_missing")
		web.ObserveDegraded(w, marker)
		web.Problem(w, http.StatusForbidden)
	}})
	w = httptest.NewRecorder()
	serveInvalid(w, httptest.NewRequest(http.MethodPost, "/items", http.NoBody))
	if strings.Contains(logs.String(), marker) || strings.Contains(logs.String(), "op_ref") || strings.Contains(logs.String(), "op_outcome") || strings.Contains(logs.String(), "degraded") {
		t.Fatalf("unrecognized operation/degraded values leaked: %s", logs.String())
	}
	spans = recorder.Ended()
	if len(spans) != 1 || strings.Contains(fmt.Sprint(spans[0].Attributes()), marker) {
		t.Fatalf("unrecognized values reached span: %v", spans)
	}
}
