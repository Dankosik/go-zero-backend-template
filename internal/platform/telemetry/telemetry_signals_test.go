package telemetry_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/rest"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

func kvAttributes(attrs []*commonpb.KeyValue) map[string]string {
	out := make(map[string]string, len(attrs))
	for _, kv := range attrs {
		switch v := kv.GetValue().GetValue().(type) {
		case *commonpb.AnyValue_StringValue:
			out[kv.GetKey()] = v.StringValue
		case *commonpb.AnyValue_IntValue:
			out[kv.GetKey()] = strings.TrimSpace(kv.GetValue().String())
		case *commonpb.AnyValue_BoolValue:
			if v.BoolValue {
				out[kv.GetKey()] = "true"
			} else {
				out[kv.GetKey()] = "false"
			}
		}
	}
	return out
}

func isLowerHex32(s string) bool {
	if len(s) != 32 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func resourceInstanceIDs(t *testing.T, capture *collectorCapture, wantService string) (traceIDs, metricIDs map[string]bool) {
	t.Helper()
	traceIDs = map[string]bool{}
	metricIDs = map[string]bool{}
	capture.mu.Lock()
	traces := append([][]byte(nil), capture.traces...)
	metrics := append([][]byte(nil), capture.metrics...)
	capture.mu.Unlock()
	for _, raw := range traces {
		var req coltracepb.ExportTraceServiceRequest
		if err := proto.Unmarshal(raw, &req); err != nil {
			t.Fatal(err)
		}
		for _, rs := range req.GetResourceSpans() {
			attrs := kvAttributes(rs.GetResource().GetAttributes())
			if attrs["service.name"] != wantService {
				t.Fatalf("trace resource service.name = %q, want %q", attrs["service.name"], wantService)
			}
			traceIDs[attrs["service.instance.id"]] = true
		}
	}
	for _, raw := range metrics {
		var req colmetricspb.ExportMetricsServiceRequest
		if err := proto.Unmarshal(raw, &req); err != nil {
			t.Fatal(err)
		}
		for _, rm := range req.GetResourceMetrics() {
			attrs := kvAttributes(rm.GetResource().GetAttributes())
			if attrs["service.name"] != wantService {
				t.Fatalf("metric resource service.name = %q, want %q", attrs["service.name"], wantService)
			}
			metricIDs[attrs["service.instance.id"]] = true
		}
	}
	return traceIDs, metricIDs
}

func TestOTLPExportAssignsDistinctOpaqueInstanceIDs(t *testing.T) {
	saveGlobals(t)
	var logs syncBuffer
	logx.SetWriter(logx.NewWriter(&logs))

	srv, caFile, captured := newTLSCollector(t, http.StatusOK)
	endpoint := strings.TrimPrefix(srv.URL, "https://")
	cfg := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 1024, MaxConcurrent: 2}

	runReplica := func() {
		rt, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
			Enabled:          true,
			Endpoint:         endpoint,
			CAFile:           caFile,
			SampleRatio:      1,
			ExportIntervalMs: 100,
		})
		if err != nil {
			t.Fatal(err)
		}
		server, err := web.NewNoStore("invitations", cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		server.Routes.AddRoutes([]rest.Route{{
			Method: http.MethodGet,
			Path:   "/ping",
			Handler: func(w http.ResponseWriter, r *http.Request) {
				web.JSON(w, http.StatusOK, map[string]string{"ok": "yes"}, "")
			},
		}})
		router, err := rest.NewServerless(server.Routes)
		if err != nil {
			t.Fatal(err)
		}
		router.Serve(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/ping", http.NoBody))
		if err := rt.Shutdown(2 * time.Second); err != nil {
			t.Fatal(err)
		}
	}

	runReplica()
	runReplica()

	traceIDs, metricIDs := resourceInstanceIDs(t, captured, "invitations")
	if len(traceIDs) != 2 || len(metricIDs) != 2 {
		t.Fatalf("expected 2 distinct service.instance.id values across replicas, got traces=%v metrics=%v", traceIDs, metricIDs)
	}
	host, _ := os.Hostname()
	for id := range metricIDs {
		if !isLowerHex32(id) {
			t.Fatalf("expected opaque 32-hex service.instance.id, got %q", id)
		}
		if !traceIDs[id] {
			t.Fatalf("metric instance id %q missing from trace resource attributes %v", id, traceIDs)
		}
		if host != "" && strings.Contains(id, strings.ToLower(host)) {
			t.Fatalf("service.instance.id %q leaked hostname %q", id, host)
		}
	}
}

func TestHTTPAndPostgresSignalClassification(t *testing.T) {
	saveGlobals(t)
	var logs syncBuffer
	logx.SetWriter(logx.NewWriter(&logs))

	srv, caFile, captured := newTLSCollector(t, http.StatusOK)
	endpoint := strings.TrimPrefix(srv.URL, "https://")
	rt, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
		Enabled:          true,
		Endpoint:         endpoint,
		CAFile:           caFile,
		SampleRatio:      1,
		ExportIntervalMs: 100,
	})
	if err != nil {
		t.Fatal(err)
	}

	poolCfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:1/invitations")
	if err != nil {
		t.Fatal(err)
	}
	poolCfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(t.Context(), poolCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	stopPool := postgres.ObservePool(pool, "app")
	defer stopPool()

	var isReady atomic.Bool
	isReady.Store(true)
	enteredSlow := make(chan struct{})
	releaseSlow := make(chan struct{})

	cfg := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 1024, MaxConcurrent: 1}
	server, err := web.NewNoStore("invitations", cfg, func(context.Context) bool {
		return isReady.Load()
	})
	if err != nil {
		t.Fatal(err)
	}

	const opRef = "abcdef0123456789"
	server.Routes.AddRoutes([]rest.Route{
		{Method: http.MethodPost, Path: "/v1/invitations", Handler: func(w http.ResponseWriter, r *http.Request) {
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
			case "dep_unavailable":
				web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
				web.ObserveOperation(w, opRef, local.OutcomeUnavailable)
				postgres.Observe(r.Context(), pool, postgres.Observation{
					Message: "invitations postgres",
					Phase:   "acquire",
					Elapsed: 50 * time.Millisecond,
					Outcome: "unavailable",
					Cause:   "deadline",
				})
				web.DependencyUnavailable(w)
			case "db_timeout":
				web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
				web.ObserveOperation(w, opRef, local.OutcomeTimeout)
				_, cause := postgres.Classify(r.Context(), &pgconn.PgError{Code: "57014"})
				postgres.Observe(r.Context(), pool, postgres.Observation{
					Message: "invitations postgres",
					Phase:   "write",
					Elapsed: 250 * time.Millisecond,
					Outcome: "timeout",
					Cause:   cause,
				})
				web.Problem(w, http.StatusGatewayTimeout)
			case "commit_unknown":
				web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
				web.ObserveOperation(w, opRef, local.OutcomeUnknown)
				postgres.Observe(r.Context(), pool, postgres.Observation{
					Message: "invitations postgres",
					Phase:   "commit",
					Elapsed: 550 * time.Millisecond,
					Outcome: "outcome_unknown",
					Cause:   "connection",
				})
				web.OutcomeUnknown(w)
			case "slow":
				close(enteredSlow)
				<-releaseSlow
				web.JSON(w, http.StatusOK, map[string]string{"ok": "yes"}, "")
			}
		}},
	})

	router, err := rest.NewServerless(server.Routes)
	if err != nil {
		t.Fatal(err)
	}

	callCase := func(caseName string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/v1/invitations", http.NoBody)
		r.Header.Set("X-Case", caseName)
		w := httptest.NewRecorder()
		router.Serve(w, r)
		return w
	}

	probeReady := func() int {
		w := httptest.NewRecorder()
		router.Serve(w, httptest.NewRequest(http.MethodGet, "/readyz", http.NoBody))
		return w.Code
	}
	if code := probeReady(); code != http.StatusOK {
		t.Fatalf("healthy /readyz returned %d", code)
	}
	isReady.Store(false)
	if code := probeReady(); code != http.StatusServiceUnavailable {
		t.Fatalf("unhealthy /readyz returned %d", code)
	}
	isReady.Store(true)
	if code := probeReady(); code != http.StatusOK {
		t.Fatalf("recovered /readyz returned %d", code)
	}

	callCase("ok")
	callCase("denied")
	callCase("source_unavailable")
	callCase("dep_unavailable")
	callCase("db_timeout")
	callCase("commit_unknown")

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
		t.Fatalf("expected 503 under admission saturation, got %d", overloaded.Code)
	}

	if err := rt.Shutdown(2 * time.Second); err != nil {
		t.Fatal(err)
	}

	seen := map[string]bool{}
	captured.mu.Lock()
	metricPayloads := append([][]byte(nil), captured.metrics...)
	captured.mu.Unlock()
	for _, raw := range metricPayloads {
		var req colmetricspb.ExportMetricsServiceRequest
		if err := proto.Unmarshal(raw, &req); err != nil {
			t.Fatal(err)
		}
		for _, rm := range req.GetResourceMetrics() {
			for _, sm := range rm.GetScopeMetrics() {
				for _, m := range sm.GetMetrics() {
					recordMetricPoints(m, seen)
				}
			}
		}
	}

	for _, want := range []string{
		"http_server_requests_total|route=/readyz|code=|status=200",
		"http_server_requests_total|route=/readyz|code=unavailable|status=503",
		"http_server_requests_total|route=/v1/invitations|code=forbidden|status=403",
		"http_server_requests_total|route=/v1/invitations|code=unavailable|status=503",
		"http_server_requests_total|route=/v1/invitations|code=dependency_unavailable|status=503",
		"http_server_requests_total|route=/v1/invitations|code=timeout|status=504",
		"http_server_requests_total|route=/v1/invitations|code=outcome_unknown|status=500",
		"access_decisions_total|kind=user|reason=action_denied",
		"access_decisions_total|kind=unknown|reason=source_unavailable",
		"idempotency_outcomes_total|route=/v1/invitations|outcome=unknown",
		"db_operations_total|phase=acquire|outcome=unavailable|cause=deadline",
		"db_operations_total|phase=write|outcome=timeout|cause=57014",
		"db_commit_outcomes_total|outcome=outcome_unknown",
		"db_pool_connections|role=app|state=max",
		"db_pool_acquire_canceled_total|role=app",
		"db_pool_empty_wait_seconds_total|role=app",
	} {
		if !seen[want] {
			t.Errorf("missing expected OTLP signal %s", want)
		}
	}
}

func recordMetricPoints(m *metricspb.Metric, seen map[string]bool) {
	switch m.GetName() {
	case "http_server_requests_total":
		for _, dp := range m.GetSum().GetDataPoints() {
			attrs := rawAttrs(dp.GetAttributes())
			seen["http_server_requests_total|route="+attrs["http.route"]+"|code="+attrs["error.type"]+"|status="+attrs["http.response.status_code"]] = true
		}
	case "access_decisions_total":
		for _, dp := range m.GetSum().GetDataPoints() {
			attrs := rawAttrs(dp.GetAttributes())
			seen["access_decisions_total|kind="+attrs["caller_kind"]+"|reason="+attrs["access_reason"]] = true
		}
	case "idempotency_outcomes_total":
		for _, dp := range m.GetSum().GetDataPoints() {
			attrs := rawAttrs(dp.GetAttributes())
			seen["idempotency_outcomes_total|route="+attrs["http.route"]+"|outcome="+attrs["op_outcome"]] = true
		}
	case "db_operations_total":
		for _, dp := range m.GetSum().GetDataPoints() {
			attrs := rawAttrs(dp.GetAttributes())
			seen["db_operations_total|phase="+attrs["db.phase"]+"|outcome="+attrs["db.outcome"]+"|cause="+attrs["db.cause"]] = true
		}
	case "db_commit_outcomes_total":
		for _, dp := range m.GetSum().GetDataPoints() {
			attrs := rawAttrs(dp.GetAttributes())
			seen["db_commit_outcomes_total|outcome="+attrs["db.outcome"]] = true
		}
	case "db_pool_connections":
		for _, dp := range m.GetGauge().GetDataPoints() {
			attrs := rawAttrs(dp.GetAttributes())
			seen["db_pool_connections|role="+attrs["db.pool.role"]+"|state="+attrs["state"]] = true
		}
	case "db_pool_acquire_canceled_total":
		for _, dp := range m.GetSum().GetDataPoints() {
			attrs := rawAttrs(dp.GetAttributes())
			seen["db_pool_acquire_canceled_total|role="+attrs["db.pool.role"]] = true
		}
	case "db_pool_empty_wait_seconds_total":
		for _, dp := range m.GetSum().GetDataPoints() {
			attrs := rawAttrs(dp.GetAttributes())
			seen["db_pool_empty_wait_seconds_total|role="+attrs["db.pool.role"]] = true
		}
	}
}

func rawAttrs(attrs []*commonpb.KeyValue) map[string]string {
	out := make(map[string]string, len(attrs))
	for _, kv := range attrs {
		switch v := kv.GetValue().GetValue().(type) {
		case *commonpb.AnyValue_StringValue:
			out[kv.GetKey()] = v.StringValue
		case *commonpb.AnyValue_IntValue:
			out[kv.GetKey()] = strings.TrimPrefix(kv.GetValue().String(), "int_value:")
		}
	}
	return out
}
