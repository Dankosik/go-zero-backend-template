package telemetry_test

import (
	"bytes"
	"compress/gzip"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/rest"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/baggage"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

func saveGlobals(t *testing.T) {
	t.Helper()
	prevTP := otel.GetTracerProvider()
	prevMP := otel.GetMeterProvider()
	prevProp := otel.GetTextMapPropagator()
	prevWriter := logx.Reset()
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetMeterProvider(prevMP)
		otel.SetTextMapPropagator(prevProp)
		logx.SetWriter(prevWriter)
	})
}

func writeCertPEM(t *testing.T, cert *x509.Certificate) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "ca.pem")
	data := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
	if err := os.WriteFile(file, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

func newTLSCollector(t *testing.T, status int) (*httptest.Server, string, *collectorCapture) {
	t.Helper()
	capture := &collectorCapture{}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var reader io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			gz, err := gzip.NewReader(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			defer gz.Close()
			reader = gz
		}
		body, _ := io.ReadAll(reader)
		capture.add(r.URL.Path, body)
		w.WriteHeader(status)
	}))
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	caFile := writeCertPEM(t, srv.Certificate())
	return srv, caFile, capture
}

type collectorCapture struct {
	mu      sync.Mutex
	traces  [][]byte
	metrics [][]byte
}

func (c *collectorCapture) add(path string, body []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	copied := append([]byte(nil), body...)
	switch path {
	case "/v1/traces":
		c.traces = append(c.traces, copied)
	case "/v1/metrics":
		c.metrics = append(c.metrics, copied)
	}
}

func TestConfigValidation(t *testing.T) {
	srv, caFile, _ := newTLSCollector(t, http.StatusOK)
	t.Chdir(t.TempDir())
	if err := os.Symlink(caFile, "system"); err != nil {
		t.Fatal(err)
	}
	endpoint := strings.TrimPrefix(srv.URL, "https://")
	valid := telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 1}
	if err := valid.Validate(); err != nil {
		t.Fatalf("rejected valid config: %v", err)
	}
	if err := (telemetry.Config{}).Validate(); err != nil {
		t.Fatalf("rejected disabled config: %v", err)
	}
	badFile := filepath.Join(t.TempDir(), "bad.pem")
	if err := os.WriteFile(badFile, []byte("not pem"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, cfg := range map[string]telemetry.Config{
		"missing endpoint":  {Enabled: true, CAFile: caFile, SampleRatio: 1},
		"url endpoint":      {Enabled: true, Endpoint: srv.URL, CAFile: caFile, SampleRatio: 1},
		"system ca":         {Enabled: true, Endpoint: endpoint, CAFile: "system", SampleRatio: 1},
		"missing ca":        {Enabled: true, Endpoint: endpoint, CAFile: filepath.Join(t.TempDir(), "none.pem"), SampleRatio: 1},
		"invalid pem":       {Enabled: true, Endpoint: endpoint, CAFile: badFile, SampleRatio: 1},
		"zero sample":       {Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 0},
		"over sample":       {Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 1.5},
		"short interval":    {Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 1, ExportIntervalMs: 50},
		"too long interval": {Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 1, ExportIntervalMs: 60001},
	} {
		if err := cfg.Validate(); !errors.Is(err, telemetry.ErrConfig) {
			t.Errorf("%s: got %v, want ErrConfig", name, err)
		}
	}
	if _, err := telemetry.Start(t.Context(), "Bad Service", telemetry.Config{}); !errors.Is(err, telemetry.ErrConfig) {
		t.Fatal("accepted invalid service name")
	}
	yamlFile := filepath.Join(t.TempDir(), "service.yaml")
	if err := os.WriteFile(yamlFile, []byte("Telemetry:\n  Enabled: true\n  Endpoint: "+endpoint+"\n  CAFile: "+caFile+"\n  SampleRatio: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var loaded struct{ Telemetry *telemetry.Config }
	if err := local.LoadWithOptional(yamlFile, &loaded); err != nil || loaded.Telemetry == nil || !loaded.Telemetry.Enabled || loaded.Telemetry.ExportIntervalMs != 0 {
		t.Fatalf("failed loading YAML telemetry config: %+v (%v)", loaded.Telemetry, err)
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestOTLPExportMarkerGate(t *testing.T) {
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

	const (
		emailMarker   = "secret-recipient@example.test"
		tokenMarker   = "eyJprivate-token-marker"
		keyMarker     = "30000000-0000-4000-8000-000000009999"
		panicMarker   = "panic-secret-marker"
		baggageMarker = "baggage-secret-marker"
		sqlMarker     = "SELECT secret_column FROM app.invitations"
		opRef         = "0123456789abcdef"
	)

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

	cfg := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 1024, MaxConcurrent: 4}
	server, err := web.NewNoStore("invitations", cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	var gotBaggage string
	server.Routes.AddRoutes([]rest.Route{
		{Method: "POST", Path: "/v1/invitations", Handler: func(w http.ResponseWriter, r *http.Request) {
			gotBaggage = baggage.FromContext(r.Context()).String()
			web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
			web.ObserveOperation(w, opRef, local.OutcomeCreated)
			ctx := local.WithOperationRef(r.Context(), opRef)
			_, cause := postgres.Classify(ctx, &pgconn.PgError{Code: "42501", Message: sqlMarker, Detail: emailMarker})
			postgres.Observe(ctx, pool, postgres.Observation{
				Message: "invitations postgres",
				Phase:   "commit",
				Elapsed: 5 * time.Millisecond,
				Outcome: "ok",
				Cause:   cause,
			})
			logx.WithContext(ctx).Infow("invitations postgres", logx.Field("email", emailMarker), logx.Field("phase", "write"))
			web.JSON(w, http.StatusCreated, map[string]string{"id": "1"}, "/v1/invitations/1")
		}},
		{Method: "POST", Path: "/v1/unknown", Handler: func(w http.ResponseWriter, r *http.Request) {
			web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
			web.ObserveOperation(w, opRef, local.OutcomeUnknown)
			web.OutcomeUnknown(w)
		}},
		{Method: "POST", Path: "/v1/degraded", Handler: func(w http.ResponseWriter, r *http.Request) {
			web.ObserveDegraded(w, web.MustDegradedReason("partial_result"))
			web.JSON(w, http.StatusOK, map[string]string{"missing": "catalog"}, "")
		}},
		{Method: "POST", Path: "/v1/panic", Handler: func(w http.ResponseWriter, r *http.Request) {
			panic(panicMarker)
		}},
	})
	router, err := rest.NewServerless(server.Routes)
	if err != nil {
		t.Fatal(err)
	}

	sendReq := func(method, target string) {
		r := httptest.NewRequest(method, target+"?email="+emailMarker, strings.NewReader(`{"email":"`+emailMarker+`"}`))
		r.Header.Set("Authorization", "Bearer "+tokenMarker)
		r.Header.Set("Idempotency-Key", `"`+keyMarker+`"`)
		r.Header.Set("Baggage", "secret="+baggageMarker)
		r.Header.Set("User-Agent", tokenMarker)
		r.Header.Set("X-Forwarded-For", "10.20.30.40")
		w := httptest.NewRecorder()
		router.Serve(w, r)
	}
	sendReq("POST", "/v1/invitations")
	sendReq("POST", "/v1/unknown")
	sendReq("POST", "/v1/degraded")
	sendReq("POST", "/v1/panic")
	sendReq("GET", "/secret/"+emailMarker)
	sendReq("DELETE", "/v1/invitations")

	if gotBaggage != "" {
		t.Fatalf("HTTP server extracted baggage: %q", gotBaggage)
	}
	if err := rt.Shutdown(2 * time.Second); err != nil {
		t.Fatalf("telemetry shutdown failed: %v", err)
	}

	captured.mu.Lock()
	tracePayloads := captured.traces
	metricPayloads := captured.metrics
	captured.mu.Unlock()
	if len(tracePayloads) == 0 || len(metricPayloads) == 0 {
		t.Fatalf("expected exported OTLP traces (%d) and metrics (%d)", len(tracePayloads), len(metricPayloads))
	}

	var spanNames []string
	var combined strings.Builder
	combined.WriteString(logs.String())
	for _, raw := range tracePayloads {
		var req coltracepb.ExportTraceServiceRequest
		if err := proto.Unmarshal(raw, &req); err != nil {
			t.Fatal(err)
		}
		combined.WriteString(req.String())
		for _, rs := range req.GetResourceSpans() {
			for _, ss := range rs.GetScopeSpans() {
				for _, sp := range ss.GetSpans() {
					spanNames = append(spanNames, sp.GetName())
				}
			}
		}
	}
	metricNames := map[string]bool{}
	for _, raw := range metricPayloads {
		var req colmetricspb.ExportMetricsServiceRequest
		if err := proto.Unmarshal(raw, &req); err != nil {
			t.Fatal(err)
		}
		combined.WriteString(req.String())
		for _, rm := range req.GetResourceMetrics() {
			for _, sm := range rm.GetScopeMetrics() {
				for _, m := range sm.GetMetrics() {
					metricNames[m.GetName()] = true
				}
			}
		}
	}
	if len(spanNames) < 6 {
		t.Fatalf("expected at least 6 exported spans, got %v", spanNames)
	}
	for _, wantMetric := range []string{
		"http_server_requests_total",
		"http_server_duration_seconds",
		"access_decisions_total",
		"idempotency_outcomes_total",
		"http_degraded_responses_total",
		"db_operations_total",
		"db_commit_outcomes_total",
		"db_pool_connections",
	} {
		if !metricNames[wantMetric] {
			t.Errorf("missing exported metric %s (got %v)", wantMetric, metricNames)
		}
	}
	all := combined.String()
	for _, secret := range []string{emailMarker, tokenMarker, keyMarker, panicMarker, baggageMarker, sqlMarker, "10.20.30.40"} {
		if strings.Contains(all, secret) {
			t.Fatalf("exported telemetry or logs leaked %q", secret)
		}
	}
}

func TestCollectorOutageNeverBlocksRequestsOrShutdown(t *testing.T) {
	saveGlobals(t)
	var logs syncBuffer
	logx.SetWriter(logx.NewWriter(&logs))

	_, caFile, _ := newTLSCollector(t, http.StatusServiceUnavailable)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan net.Conn, 16)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepted <- c
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		for {
			select {
			case c := <-accepted:
				_ = c.Close()
			default:
				return
			}
		}
	})

	rt, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
		Enabled:          true,
		Endpoint:         ln.Addr().String(),
		CAFile:           caFile,
		SampleRatio:      1,
		ExportIntervalMs: 100,
	})
	if err != nil {
		t.Fatal(err)
	}

	cfg := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 1024, MaxConcurrent: 4}
	server, err := web.NewNoStore("invitations", cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	server.Routes.AddRoutes([]rest.Route{{Method: "GET", Path: "/ping", Handler: func(w http.ResponseWriter, r *http.Request) {
		web.JSON(w, http.StatusOK, map[string]string{"ok": "yes"}, "")
	}}})
	router, err := rest.NewServerless(server.Routes)
	if err != nil {
		t.Fatal(err)
	}

	startReq := time.Now()
	for range 100 {
		w := httptest.NewRecorder()
		router.Serve(w, httptest.NewRequest(http.MethodGet, "/ping", http.NoBody))
		if w.Code != http.StatusOK {
			t.Fatalf("request failed during collector outage: %d", w.Code)
		}
	}
	if elapsed := time.Since(startReq); elapsed > 2*time.Second {
		t.Fatalf("requests blocked on collector blackhole: %v", elapsed)
	}

	startStop := time.Now()
	_ = rt.Shutdown(300 * time.Millisecond)
	if elapsed := time.Since(startStop); elapsed > 1200*time.Millisecond {
		t.Fatalf("telemetry shutdown was not bounded: %v", elapsed)
	}
	if strings.Contains(logs.String(), ln.Addr().String()) || strings.Contains(logs.String(), "127.0.0.1") {
		t.Fatalf("collector outage leaked endpoint address in logs: %s", logs.String())
	}
}
