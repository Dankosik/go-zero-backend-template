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

	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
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

func (c *collectorCapture) snapshot() (traces, metrics [][]byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([][]byte(nil), c.traces...), append([][]byte(nil), c.metrics...)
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
		traceID       = "4bf92f3577b34da6a3ce929d0e0e4736"
		emailMarker   = "secret-recipient@example.test"
		tokenMarker   = "eyJprivate-token-marker"
		baggageMarker = "baggage-secret-marker"
		errorMarker   = "raw-error-secret-marker"
		opRef         = "0123456789abcdef"
	)

	carrier := propagation.MapCarrier{
		"traceparent": "00-" + traceID + "-00f067aa0ba902b7-01",
		"baggage":     "secret=" + baggageMarker,
	}
	extracted := otel.GetTextMapPropagator().Extract(t.Context(), carrier)
	if got := baggage.FromContext(extracted).String(); got != "" {
		t.Fatalf("propagator extracted baggage: %q", got)
	}
	if sc := trace.SpanContextFromContext(extracted); sc.TraceID().String() != traceID {
		t.Fatalf("extracted trace = %s, want %s", sc.TraceID(), traceID)
	}

	spanCtx, span := otel.Tracer("telemetry-test").Start(extracted, "telemetry.write",
		trace.WithAttributes(attribute.String("operation.ref", opRef)),
	)
	counter, err := otel.Meter("telemetry-test").Int64Counter("telemetry_test_ops_total")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(spanCtx, 1)
	logCtx := local.WithOperationRef(spanCtx, opRef)
	logx.WithContext(logCtx).Infow("telemetry_check",
		logx.Field("phase", "write"),
		logx.Field("email", emailMarker),
		logx.Field("token", tokenMarker),
	)
	logx.WithContext(logCtx).Error("raw failure: " + errorMarker)
	span.End()

	if err := rt.Shutdown(2 * time.Second); err != nil {
		t.Fatalf("telemetry shutdown failed: %v", err)
	}

	tracePayloads, metricPayloads := captured.snapshot()
	if len(tracePayloads) == 0 || len(metricPayloads) == 0 {
		t.Fatalf("expected exported OTLP traces (%d) and metrics (%d)", len(tracePayloads), len(metricPayloads))
	}

	var spanNames []string
	var combined strings.Builder
	logOut := logs.String()
	combined.WriteString(logOut)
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
	if len(spanNames) != 1 || spanNames[0] != "telemetry.write" {
		t.Fatalf("exported spans = %v, want [telemetry.write]", spanNames)
	}
	if !metricNames["telemetry_test_ops_total"] {
		t.Fatalf("missing exported metric telemetry_test_ops_total (got %v)", metricNames)
	}
	if !strings.Contains(logOut, `"phase":"write"`) || !strings.Contains(logOut, `"op_ref":"`+opRef+`"`) {
		t.Fatalf("expected safe structured fields in logs: %s", logOut)
	}
	all := combined.String()
	for _, secret := range []string{emailMarker, tokenMarker, baggageMarker, errorMarker} {
		if strings.Contains(all, secret) {
			t.Fatalf("exported telemetry or logs leaked %q", secret)
		}
	}
}

func TestOTLPExportAssignsDistinctOpaqueInstanceIDs(t *testing.T) {
	saveGlobals(t)
	var logs syncBuffer
	logx.SetWriter(logx.NewWriter(&logs))

	srv, caFile, captured := newTLSCollector(t, http.StatusOK)
	endpoint := strings.TrimPrefix(srv.URL, "https://")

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
		spanCtx, span := otel.Tracer("telemetry-test").Start(t.Context(), "replica.ping")
		counter, err := otel.Meter("telemetry-test").Int64Counter("replica_ticks_total")
		if err != nil {
			t.Fatal(err)
		}
		counter.Add(spanCtx, 1)
		span.End()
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
		if !isLowerHex32(id) || !traceIDs[id] {
			t.Fatalf("invalid or mismatched service.instance.id %q (traces=%v)", id, traceIDs)
		}
		if host != "" && strings.Contains(id, strings.ToLower(host)) {
			t.Fatalf("service.instance.id %q leaked hostname %q", id, host)
		}
	}
}

func resourceInstanceIDs(t *testing.T, capture *collectorCapture, wantService string) (traceIDs, metricIDs map[string]bool) {
	t.Helper()
	traceIDs, metricIDs = map[string]bool{}, map[string]bool{}
	traces, metrics := capture.snapshot()
	checkResource := func(kind string, attrs []*commonpb.KeyValue, dst map[string]bool) {
		var service, instance string
		for _, kv := range attrs {
			switch kv.GetKey() {
			case "service.name":
				service = kv.GetValue().GetStringValue()
			case "service.instance.id":
				instance = kv.GetValue().GetStringValue()
			}
		}
		if service != wantService {
			t.Fatalf("%s resource service.name = %q, want %q", kind, service, wantService)
		}
		dst[instance] = true
	}
	for _, raw := range traces {
		var req coltracepb.ExportTraceServiceRequest
		if err := proto.Unmarshal(raw, &req); err != nil {
			t.Fatal(err)
		}
		for _, rs := range req.GetResourceSpans() {
			checkResource("trace", rs.GetResource().GetAttributes(), traceIDs)
		}
	}
	for _, raw := range metrics {
		var req colmetricspb.ExportMetricsServiceRequest
		if err := proto.Unmarshal(raw, &req); err != nil {
			t.Fatal(err)
		}
		for _, rm := range req.GetResourceMetrics() {
			checkResource("metric", rm.GetResource().GetAttributes(), metricIDs)
		}
	}
	return traceIDs, metricIDs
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

	counter, err := otel.Meter("telemetry-test").Int64Counter("outage_requests_total")
	if err != nil {
		t.Fatal(err)
	}
	tracer := otel.Tracer("telemetry-test")
	startEmit := time.Now()
	for range 100 {
		ctx, span := tracer.Start(t.Context(), "ping")
		counter.Add(ctx, 1)
		span.End()
	}
	if elapsed := time.Since(startEmit); elapsed > 2*time.Second {
		t.Fatalf("instrumentation blocked on collector blackhole: %v", elapsed)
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
