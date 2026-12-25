package web_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/logx/logtest"
	"github.com/zeromicro/go-zero/rest"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

func TestAccessInHTTPCompletion(t *testing.T) {
	const marker = "private-marker"
	recorder := recordSpans(t)
	wrap := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
			ctx := logx.ContextWithFields(r.Context(), logx.Field("account", marker))
			next(transparentWriter{w}, r.WithContext(ctx))
			web.ObserveAccess(w, local.CallerService, local.AccessPeerDenied)
		}
	}
	for _, tc := range []struct {
		kind   local.CallerKind
		reason local.AccessReason
		status int
		code   string
	}{
		{local.CallerUnknown, local.AccessMissingCaller, 401, "unauthorized"},
		{local.CallerService, local.AccessCallerKindDenied, 403, "forbidden"},
		{local.CallerDelegated, local.AccessPeerDenied, 403, "forbidden"},
		{local.CallerDelegated, local.AccessDelegationDenied, 403, "forbidden"},
		{local.CallerUser, local.AccessActionDenied, 403, "forbidden"},
		{local.CallerUser, local.AccessResourceDenied, 404, "not_found"},
		{local.CallerUser, local.AccessReplayDenied, 403, "forbidden"},
		{local.CallerUser, local.AccessSourceUnavailable, 503, "dependency_unavailable"},
		{local.CallerUser, local.AccessSourceTimeout, 504, "timeout"},
	} {
		t.Run(string(tc.reason), func(t *testing.T) {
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
			checkAccessFields(t, logs.Bytes(), string(tc.kind), string(tc.reason))
			public := fmt.Sprint(w.Result().Header, w.Body)
			if strings.Contains(public, string(tc.reason)) || strings.Contains(public+logs.String(), marker) {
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
		kind       local.CallerKind
		reason     local.AccessReason
		wantKind   string
		wantReason string
	}{
		{local.CallerKind(marker), local.AccessActionDenied, "unknown", "action_denied"},
		{local.CallerUser, local.AccessReason(marker), "", ""},
	} {
		serve := mounted(t, nil, rest.Route{Method: "GET", Path: "/", Handler: func(w http.ResponseWriter, r *http.Request) {
			web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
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
	domainReason, err := web.ParseDegradedReason("inventory_fallback")
	if err != nil || domainReason.String() != "inventory_fallback" {
		t.Fatalf("ParseDegradedReason = (%q, %v), want inventory_fallback", domainReason, err)
	}
	staleRead := web.MustDegradedReason("stale_read")
	if invalid, err := web.ParseDegradedReason(marker); !errors.Is(err, web.ErrInvalidDegradedReason) || invalid.String() != "" {
		t.Fatalf("ParseDegradedReason(%q) = (%q, %v), want ErrInvalidDegradedReason", marker, invalid, err)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("MustDegradedReason accepted invalid reason")
			}
		}()
		_ = web.MustDegradedReason(marker)
	}()

	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMeter := otel.GetMeterProvider()
	otel.SetMeterProvider(meterProvider)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMeter)
		if err := meterProvider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})

	recorder := recordSpans(t)
	serve := mounted(t, nil, rest.Route{Method: "POST", Path: "/items", Handler: func(w http.ResponseWriter, r *http.Request) {
		web.ObserveOperation(w, ref, "")
		web.ObserveOperation(w, "", local.OutcomeReplayed)
		web.ObserveDegraded(w, domainReason)
		web.JSON(w, http.StatusCreated, map[string]int{"id": 1}, "/items/1")
		web.ObserveOperation(w, "fedcba9876543210", local.OutcomeCreated)
		web.ObserveDegraded(w, staleRead)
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
	if event["op_ref"] != ref || event["op_outcome"] != "replayed" || event["degraded"] != "inventory_fallback" {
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
	if attrs["operation.ref"] != ref || attrs["operation.outcome"] != "replayed" || attrs["http.response.degraded"] != "inventory_fallback" {
		t.Fatalf("unexpected span attributes: %v", attrs)
	}

	recorder.Reset()
	logs.Reset()
	serveInvalid := mounted(t, nil, rest.Route{Method: "POST", Path: "/items", Handler: func(w http.ResponseWriter, r *http.Request) {
		web.ObserveOperation(w, ref, local.OutcomeCreated)
		web.ObserveOperation(w, marker, local.OperationOutcome(marker))
		web.ObserveDegraded(w, domainReason)
		web.ObserveDegraded(w, web.DegradedReason{})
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

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	var degradedPoints []metricdata.DataPoint[int64]
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "http_degraded_responses_total" {
				sum, ok := m.Data.(metricdata.Sum[int64])
				if !ok {
					t.Fatalf("unexpected metric data type %T", m.Data)
				}
				degradedPoints = sum.DataPoints
			}
		}
	}
	if len(degradedPoints) != 1 || degradedPoints[0].Value != 1 {
		t.Fatalf("degraded metric points = %+v, want single count=1", degradedPoints)
	}
	wantSet := attribute.NewSet(
		attribute.String("http.route", "/items"),
		attribute.String("degraded", "inventory_fallback"),
	)
	if !degradedPoints[0].Attributes.Equals(&wantSet) {
		t.Fatalf("degraded metric attributes = %v, want %v", degradedPoints[0].Attributes.ToSlice(), wantSet.ToSlice())
	}
}

func TestHTTPMetricsClassification(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMeter := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMeter)
		if err := mp.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	logtest.Discard(t)

	var isReady atomic.Bool
	isReady.Store(true)
	enteredSlow := make(chan struct{})
	releaseSlow := make(chan struct{})

	const opRef = "abcdef0123456789"
	c := config()
	c.TimeoutMillis = 1000
	serve := mountConfig(t, c, func(context.Context) bool { return isReady.Load() }, rest.Route{
		Method: http.MethodPost,
		Path:   "/v1/invitations",
		Handler: func(w http.ResponseWriter, r *http.Request) {
			switch r.Header.Get("X-Case") {
			case "ok":
				web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
				web.ObserveOperation(w, opRef, local.OutcomeCreated)
				web.JSON(w, http.StatusCreated, map[string]string{"id": "1"}, "/v1/invitations/1")
			case "denied":
				web.ObserveAccess(w, local.CallerUser, local.AccessActionDenied)
				web.Problem(w, http.StatusForbidden)
			case "source_unavailable":
				web.ObserveAccess(w, local.CallerUnknown, local.AccessSourceUnavailable)
				web.DependencyUnavailable(w)
			case "timeout":
				web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
				web.ObserveOperation(w, opRef, local.OutcomeTimeout)
				web.Problem(w, http.StatusGatewayTimeout)
			case "commit_unknown":
				web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
				web.ObserveOperation(w, opRef, local.OutcomeUnknown)
				web.OutcomeUnknown(w)
			case "slow":
				close(enteredSlow)
				<-releaseSlow
				web.JSON(w, http.StatusOK, map[string]string{"ok": "yes"}, "")
			}
		},
	})

	callCase := func(caseName string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/v1/invitations", http.NoBody)
		r.Header.Set("X-Case", caseName)
		w := httptest.NewRecorder()
		serve(w, r)
		return w
	}

	if code := get(serve, "/readyz").Code; code != http.StatusOK {
		t.Fatalf("healthy /readyz = %d", code)
	}
	isReady.Store(false)
	if code := get(serve, "/readyz").Code; code != http.StatusServiceUnavailable {
		t.Fatalf("unhealthy /readyz = %d", code)
	}
	isReady.Store(true)

	for _, name := range []string{"ok", "denied", "source_unavailable", "timeout", "commit_unknown"} {
		callCase(name)
	}
	slowDone := make(chan struct{})
	go func() {
		defer close(slowDone)
		callCase("slow")
	}()
	<-enteredSlow
	overloaded := callCase("ok")
	close(releaseSlow)
	<-slowDone
	if overloaded.Code != http.StatusServiceUnavailable {
		t.Fatalf("overload status = %d, want 503", overloaded.Code)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	byName := map[string]metricdata.Metrics{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			byName[m.Name] = m
		}
	}

	hasIntPoint := func(metricName string, want attribute.Set) bool {
		sum, ok := byName[metricName].Data.(metricdata.Sum[int64])
		if !ok {
			t.Fatalf("missing int64 sum metric %s", metricName)
		}
		for _, dp := range sum.DataPoints {
			if dp.Attributes.Equals(&want) && dp.Value > 0 {
				return true
			}
		}
		return false
	}

	reqAttr := func(method, route string, status int, errType string) attribute.Set {
		attrs := []attribute.KeyValue{
			attribute.String("http.request.method", method),
			attribute.String("http.route", route),
			attribute.Int("http.response.status_code", status),
		}
		if errType != "" {
			attrs = append(attrs, attribute.String("error.type", errType))
		}
		return attribute.NewSet(attrs...)
	}

	for _, want := range []attribute.Set{
		reqAttr(http.MethodGet, "/readyz", http.StatusOK, ""),
		reqAttr(http.MethodGet, "/readyz", http.StatusServiceUnavailable, "unavailable"),
		reqAttr(http.MethodPost, "/v1/invitations", http.StatusCreated, ""),
		reqAttr(http.MethodPost, "/v1/invitations", http.StatusForbidden, "forbidden"),
		reqAttr(http.MethodPost, "/v1/invitations", http.StatusServiceUnavailable, "unavailable"),
		reqAttr(http.MethodPost, "/v1/invitations", http.StatusServiceUnavailable, "dependency_unavailable"),
		reqAttr(http.MethodPost, "/v1/invitations", http.StatusGatewayTimeout, "timeout"),
		reqAttr(http.MethodPost, "/v1/invitations", http.StatusInternalServerError, "outcome_unknown"),
	} {
		if !hasIntPoint("http_server_requests_total", want) {
			t.Errorf("missing http_server_requests_total point %v", want.ToSlice())
		}
	}

	for _, want := range []attribute.Set{
		attribute.NewSet(attribute.String("caller_kind", "user"), attribute.String("access_reason", "action_denied")),
		attribute.NewSet(attribute.String("caller_kind", "unknown"), attribute.String("access_reason", "source_unavailable")),
	} {
		if !hasIntPoint("access_decisions_total", want) {
			t.Errorf("missing access_decisions_total point %v", want.ToSlice())
		}
	}

	for _, want := range []attribute.Set{
		attribute.NewSet(attribute.String("http.route", "/v1/invitations"), attribute.String("op_outcome", "created")),
		attribute.NewSet(attribute.String("http.route", "/v1/invitations"), attribute.String("op_outcome", "unknown")),
	} {
		if !hasIntPoint("idempotency_outcomes_total", want) {
			t.Errorf("missing idempotency_outcomes_total point %v", want.ToSlice())
		}
	}

	durHist, ok := byName["http_server_duration_seconds"].Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatal("missing http_server_duration_seconds histogram")
	}
	var durCount uint64
	for _, dp := range durHist.DataPoints {
		if _, hasErr := dp.Attributes.Value("error.type"); hasErr {
			t.Fatalf("http_server_duration_seconds unexpectedly carried error.type: %v", dp.Attributes.ToSlice())
		}
		durCount += dp.Count
	}
	if durCount != 9 {
		t.Fatalf("http_server_duration_seconds count = %d, want 9", durCount)
	}
}
