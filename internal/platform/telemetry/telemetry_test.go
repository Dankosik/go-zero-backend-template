package telemetry_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"log/slog"
	"math"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/internal/platform/telemetry"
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

func saveGlobals(t *testing.T) {
	t.Helper()
	oteltest.IsolateGlobals(t)
	prev := slog.Default()
	slog.SetDefault(local.NewLogger(io.Discard))
	t.Cleanup(func() { slog.SetDefault(prev) })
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

func otlpCaptureHandler(capture *collectorCapture, status int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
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
	}
}

func newTLSCollector(t *testing.T, status int) (*httptest.Server, string, *collectorCapture) {
	t.Helper()
	capture := &collectorCapture{}
	srv := httptest.NewTestServer(t, otlpCaptureHandler(capture, status))
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	srv.StartTLS()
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
	copied := bytes.Clone(body)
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
	return slices.Clone(c.traces), slices.Clone(c.metrics)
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
	for _, tc := range []struct {
		field string
		cfg   telemetry.Config
	}{
		{"Endpoint", telemetry.Config{Enabled: true, CAFile: caFile, SampleRatio: 1}},
		{"Endpoint", telemetry.Config{Enabled: true, Endpoint: srv.URL, CAFile: caFile, SampleRatio: 1}},
		{"CAFile", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: "system", SampleRatio: 1}},
		{"CAFile", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: filepath.Join(t.TempDir(), "none.pem"), SampleRatio: 1}},
		{"CAFile", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: badFile, SampleRatio: 1}},
		{"SampleRatio", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 0}},
		{"SampleRatio", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: -0.5}},
		{"SampleRatio", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: math.NaN()}},
		{"SampleRatio", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: math.Inf(1)}},
		{"SampleRatio", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 1.5}},
		{"ExportIntervalMs", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 1, ExportIntervalMs: 50}},
		{"ExportIntervalMs", telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 1, ExportIntervalMs: 60001}},
	} {
		err := tc.cfg.Validate()
		if !errors.Is(err, telemetry.ErrConfig) || !strings.Contains(err.Error(), tc.field) ||
			strings.Contains(err.Error(), endpoint) || strings.Contains(err.Error(), tc.cfg.CAFile) {
			t.Errorf("expected safe ErrConfig identifying %s, got %v", tc.field, err)
		}
	}
	if _, err := telemetry.Start(t.Context(), "Bad Service", telemetry.Config{}); !errors.Is(err, telemetry.ErrConfig) {
		t.Fatal("accepted invalid service name")
	}
	yamlFile := filepath.Join(t.TempDir(), "service.yaml")
	if err := os.WriteFile(yamlFile, []byte("Telemetry:\n  Enabled: true\n  Endpoint: "+endpoint+"\n  CAFile: "+caFile+"\n  SampleRatio: 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var loaded struct {
		Telemetry *telemetry.Config `yaml:"Telemetry"`
	}
	if err := local.Load(yamlFile, &loaded); err != nil || loaded.Telemetry == nil || !loaded.Telemetry.Enabled || loaded.Telemetry.ExportIntervalMs != 0 {
		t.Fatalf("failed loading YAML telemetry config: %+v (%v)", loaded.Telemetry, err)
	}
}

func TestOTLPExportMarkerGate(t *testing.T) {
	saveGlobals(t)
	logs := captureLogs(t)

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
	t.Cleanup(func() { _ = rt.Shutdown(2 * time.Second) })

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
	logCtx := correlation.WithOperationRef(spanCtx, opRef)
	slog.InfoContext(logCtx, "telemetry_check",
		slog.String("phase", "write"),
		slog.String("authorization", "Bearer "+emailMarker),
		slog.String("token", tokenMarker),
	)
	otel.Handle(errors.New("raw failure: " + errorMarker))
	span.End()

	if err := rt.Shutdown(2 * time.Second); err != nil {
		t.Fatalf("telemetry shutdown failed: %v", err)
	}
	if err := rt.Shutdown(2 * time.Second); err != nil {
		t.Fatalf("repeated telemetry shutdown failed: %v", err)
	}

	traceReqs, metricReqs := unmarshalOTLP(t, captured)
	if len(traceReqs) == 0 || len(metricReqs) == 0 {
		t.Fatalf("expected exported OTLP traces (%d) and metrics (%d)", len(traceReqs), len(metricReqs))
	}

	var spanNames []string
	var combined strings.Builder
	logOut := logs.String()
	combined.WriteString(logOut)
	for _, req := range traceReqs {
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
	for _, req := range metricReqs {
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
	if !strings.Contains(logOut, `"phase":"write"`) || !strings.Contains(logOut, `"op_ref":"`+opRef+`"`) || !strings.Contains(logOut, `"trace_id":"`+traceID+`"`) || !strings.Contains(logOut, `"telemetry delivery failed"`) {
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
	_ = captureLogs(t)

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
		t.Cleanup(func() { _ = rt.Shutdown(2 * time.Second) })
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
		parsed, err := uuid.Parse(id)
		if err != nil || parsed == uuid.Nil() || parsed.String() != id || parsed[6]>>4 != 4 || parsed[8]>>6 != 2 || !traceIDs[id] {
			t.Fatalf("invalid or mismatched service.instance.id %q (traces=%v)", id, traceIDs)
		}
		if host != "" && strings.Contains(id, strings.ToLower(host)) {
			t.Fatalf("service.instance.id %q leaked hostname %q", id, host)
		}
	}
}

func unmarshalOTLP(t *testing.T, capture *collectorCapture) ([]*coltracepb.ExportTraceServiceRequest, []*colmetricspb.ExportMetricsServiceRequest) {
	t.Helper()
	traces, metrics := capture.snapshot()
	traceReqs := make([]*coltracepb.ExportTraceServiceRequest, len(traces))
	for i, raw := range traces {
		req := new(coltracepb.ExportTraceServiceRequest)
		if err := proto.Unmarshal(raw, req); err != nil {
			t.Fatal(err)
		}
		traceReqs[i] = req
	}
	metricReqs := make([]*colmetricspb.ExportMetricsServiceRequest, len(metrics))
	for i, raw := range metrics {
		req := new(colmetricspb.ExportMetricsServiceRequest)
		if err := proto.Unmarshal(raw, req); err != nil {
			t.Fatal(err)
		}
		metricReqs[i] = req
	}
	return traceReqs, metricReqs
}

func resourceInstanceIDs(t *testing.T, capture *collectorCapture, wantService string) (traceIDs, metricIDs map[string]bool) {
	t.Helper()
	traceIDs, metricIDs = map[string]bool{}, map[string]bool{}
	traceReqs, metricReqs := unmarshalOTLP(t, capture)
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
	for _, req := range traceReqs {
		for _, rs := range req.GetResourceSpans() {
			checkResource("trace", rs.GetResource().GetAttributes(), traceIDs)
		}
	}
	for _, req := range metricReqs {
		for _, rm := range req.GetResourceMetrics() {
			checkResource("metric", rm.GetResource().GetAttributes(), metricIDs)
		}
	}
	return traceIDs, metricIDs
}

func newLoopbackCert(t *testing.T) (tls.Certificate, string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	caFile := writeCertPEM(t, parsed)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv, Leaf: parsed}, caFile
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !cond() {
		t.Fatal(msg)
	}
}

func newLoopbackTLSServer(t *testing.T, tlsCfg *tls.Config, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewTestServer(t, handler)
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.TLS = tlsCfg
	srv.StartTLS()
	return srv
}

func decodeOTLPNames(t *testing.T, capture *collectorCapture) (spans map[string]bool, metrics map[string]bool) {
	t.Helper()
	spans, metrics = map[string]bool{}, map[string]bool{}
	traceReqs, metricReqs := unmarshalOTLP(t, capture)
	for _, req := range traceReqs {
		for _, rs := range req.GetResourceSpans() {
			for _, ss := range rs.GetScopeSpans() {
				for _, sp := range ss.GetSpans() {
					spans[sp.GetName()] = true
				}
			}
		}
	}
	for _, req := range metricReqs {
		for _, rm := range req.GetResourceMetrics() {
			for _, sm := range rm.GetScopeMetrics() {
				for _, m := range sm.GetMetrics() {
					metrics[m.GetName()] = true
				}
			}
		}
	}
	return spans, metrics
}

func TestCollectorOutageNeverBlocksRequestsOrShutdown(t *testing.T) {
	saveGlobals(t)
	logs := captureLogs(t)

	_, caFile, _ := newTLSCollector(t, http.StatusServiceUnavailable)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	accepted := make(chan net.Conn, 64)
	go func() {
		defer close(accepted)
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			select {
			case accepted <- c:
			default:
				_ = c.Close()
			}
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		for c := range accepted {
			_ = c.Close()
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
	t.Cleanup(func() { _ = rt.Shutdown(2 * time.Second) })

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

	waitUntil(t, 2*time.Second, func() bool {
		return strings.Contains(logs.String(), "telemetry delivery failed")
	}, "expected telemetry delivery failed log during collector blackhole")

	startStop := time.Now()
	_ = rt.Shutdown(300 * time.Millisecond)
	if elapsed := time.Since(startStop); elapsed > 1200*time.Millisecond {
		t.Fatalf("telemetry shutdown was not bounded: %v", elapsed)
	}
	logOut := logs.String()
	if !strings.Contains(logOut, "telemetry delivery failed") {
		t.Fatalf("missing classified delivery failure log: %s", logOut)
	}
	for _, secret := range []string{ln.Addr().String(), "127.0.0.1", "handshake", "EOF"} {
		if strings.Contains(logOut, secret) {
			t.Fatalf("collector outage leaked %q in logs: %s", secret, logOut)
		}
	}
}

func TestOTLPCollectorRestartRecovery(t *testing.T) {
	saveGlobals(t)
	logs := captureLogs(t)

	cert, caFile := newLoopbackCert(t)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}

	rt, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
		Enabled:          true,
		Endpoint:         addr,
		CAFile:           caFile,
		SampleRatio:      1,
		ExportIntervalMs: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = rt.Shutdown(2 * time.Second)
	})

	counter, err := otel.Meter("telemetry-test").Int64Counter("recovery_ops_total")
	if err != nil {
		t.Fatal(err)
	}
	tracer := otel.Tracer("telemetry-test")

	outageCtx, outageSpan := tracer.Start(t.Context(), "outage.span")
	counter.Add(outageCtx, 1)
	outageSpan.End()

	waitUntil(t, 2*time.Second, func() bool {
		return strings.Contains(logs.String(), "telemetry delivery failed")
	}, "expected telemetry delivery failed while collector was down")

	outageLogs := logs.String()
	for _, secret := range []string{addr, "127.0.0.1", "connection refused"} {
		if strings.Contains(outageLogs, secret) {
			t.Fatalf("outage log leaked %q: %s", secret, outageLogs)
		}
	}

	ln2, err := net.Listen("tcp4", addr)
	if err != nil {
		t.Fatal(err)
	}
	capture := &collectorCapture{}
	srv := httptest.NewUnstartedServer(otlpCaptureHandler(capture, http.StatusOK))
	_ = srv.Listener.Close()
	srv.Listener = ln2
	srv.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	recCtx, recSpan := tracer.Start(t.Context(), "recovered.span")
	counter.Add(recCtx, 1)
	recSpan.End()

	waitUntil(t, 3*time.Second, func() bool {
		spans, metrics := decodeOTLPNames(t, capture)
		return spans["recovered.span"] && metrics["recovery_ops_total"]
	}, "expected collector to receive both traces and metrics after restart")

	if err := rt.Shutdown(2 * time.Second); err != nil {
		t.Fatalf("shutdown after recovery failed: %v", err)
	}
}

func TestOTLPRejectsTLS12Collector(t *testing.T) {
	saveGlobals(t)
	logs := captureLogs(t)

	cert, caFile := newLoopbackCert(t)
	var hits atomic.Int32
	srv := newLoopbackTLSServer(t, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		MaxVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}, func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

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
	t.Cleanup(func() { _ = rt.Shutdown(2 * time.Second) })

	ctx, span := otel.Tracer("telemetry-test").Start(t.Context(), "tls12.span")
	counter, err := otel.Meter("telemetry-test").Int64Counter("tls12_ops_total")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(ctx, 1)
	span.End()

	waitUntil(t, 2*time.Second, func() bool {
		return strings.Contains(logs.String(), "telemetry delivery failed")
	}, "expected delivery failure against TLS 1.2 collector")

	_ = rt.Shutdown(2 * time.Second)
	if got := hits.Load(); got != 0 {
		t.Fatalf("TLS 1.2 collector received %d HTTP requests, want 0", got)
	}
	logOut := logs.String()
	for _, secret := range []string{endpoint, "127.0.0.1", "protocol version"} {
		if strings.Contains(logOut, secret) {
			t.Fatalf("TLS 1.2 rejection leaked %q in logs: %s", secret, logOut)
		}
	}
}

func TestOTLPDoesNotFollowRedirects(t *testing.T) {
	saveGlobals(t)
	logs := captureLogs(t)

	cert, caFile := newLoopbackCert(t)
	var targetHits atomic.Int32
	targetSrv := newLoopbackTLSServer(t, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}}, func(w http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusOK)
	})

	var redirectHits atomic.Int32
	redirectSrv := newLoopbackTLSServer(t, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}}, func(w http.ResponseWriter, r *http.Request) {
		redirectHits.Add(1)
		http.Redirect(w, r, targetSrv.URL+r.URL.Path, http.StatusFound)
	})

	rt, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
		Enabled:          true,
		Endpoint:         strings.TrimPrefix(redirectSrv.URL, "https://"),
		CAFile:           caFile,
		SampleRatio:      1,
		ExportIntervalMs: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Shutdown(2 * time.Second) })

	ctx, span := otel.Tracer("telemetry-test").Start(t.Context(), "redirect.span")
	counter, err := otel.Meter("telemetry-test").Int64Counter("redirect_ops_total")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(ctx, 1)
	span.End()

	waitUntil(t, 2*time.Second, func() bool {
		return redirectHits.Load() > 0 && strings.Contains(logs.String(), "telemetry delivery failed")
	}, "expected redirect response to trigger delivery failure")

	_ = rt.Shutdown(2 * time.Second)
	if got := targetHits.Load(); got != 0 {
		t.Fatalf("exporter followed 302 redirect (%d hits on redirect target)", got)
	}
}

func TestOTLPBoundsCollectorResponseSize(t *testing.T) {
	makeReply := func(size int) []byte {
		b := protowire.AppendTag(nil, 99, protowire.BytesType)
		return protowire.AppendBytes(b, bytes.Repeat([]byte{'x'}, size))
	}
	withinLimit := makeReply(32 << 10)
	oversized := makeReply(65 << 10)

	for _, tc := range []struct {
		name       string
		bigPath    string
		payload    []byte
		wantReject bool
	}{
		{name: "within_limit", bigPath: "", payload: withinLimit, wantReject: false},
		{name: "traces_oversized", bigPath: "/v1/traces", payload: oversized, wantReject: true},
		{name: "metrics_oversized", bigPath: "/v1/metrics", payload: oversized, wantReject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			saveGlobals(t)
			logs := captureLogs(t)

			cert, caFile := newLoopbackCert(t)
			var traceHits, metricHits atomic.Int32
			srv := newLoopbackTLSServer(t, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}}, func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				switch r.URL.Path {
				case "/v1/traces":
					traceHits.Add(1)
				case "/v1/metrics":
					metricHits.Add(1)
				}
				w.Header().Set("Content-Type", "application/x-protobuf")
				w.WriteHeader(http.StatusOK)
				if tc.bigPath == "" || r.URL.Path == tc.bigPath {
					_, _ = w.Write(tc.payload)
				}
			})

			rt, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
				Enabled:          true,
				Endpoint:         strings.TrimPrefix(srv.URL, "https://"),
				CAFile:           caFile,
				SampleRatio:      1,
				ExportIntervalMs: 5000,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = rt.Shutdown(2 * time.Second) })

			ctx, span := otel.Tracer("telemetry-test").Start(t.Context(), "oversized.span")
			counter, err := otel.Meter("telemetry-test").Int64Counter("oversized_ops_total")
			if err != nil {
				t.Fatal(err)
			}
			counter.Add(ctx, 1)
			span.End()

			shutdownErr := rt.Shutdown(2 * time.Second)
			if traceHits.Load() == 0 || metricHits.Load() == 0 {
				t.Fatalf("%s: collector did not receive both trace (%d) and metric (%d) exports", tc.name, traceHits.Load(), metricHits.Load())
			}
			failed := shutdownErr != nil || strings.Contains(logs.String(), "telemetry delivery failed")
			if failed != tc.wantReject {
				t.Fatalf("%s: rejected=%v (shutdownErr=%v, logs=%q), want %v", tc.name, failed, shutdownErr, logs.String(), tc.wantReject)
			}
		})
	}
}

func TestOTLPPostTLSHangRespectsExportTimeoutAndShutdown(t *testing.T) {
	saveGlobals(t)
	logs := captureLogs(t)

	cert, caFile := newLoopbackCert(t)
	entered := make(chan struct{}, 16)
	aborted := make(chan struct{}, 16)
	release := make(chan struct{})
	srv := newLoopbackTLSServer(t, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}}, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
			select {
			case aborted <- struct{}{}:
			default:
			}
		case <-release:
			w.WriteHeader(http.StatusOK)
		}
	})
	t.Cleanup(func() { close(release) })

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
	t.Cleanup(func() { _ = rt.Shutdown(2 * time.Second) })

	counter, err := otel.Meter("telemetry-test").Int64Counter("hang_ops_total")
	if err != nil {
		t.Fatal(err)
	}
	tracer := otel.Tracer("telemetry-test")
	ctx, span := tracer.Start(t.Context(), "hang.first")
	counter.Add(ctx, 1)
	span.End()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("collector never received post-TLS export request")
	}
	select {
	case <-aborted:
	case <-time.After(2 * time.Second):
		t.Fatal("stalled post-TLS export did not time out within exportTimeout")
	}
	waitUntil(t, 2*time.Second, func() bool {
		return strings.Contains(logs.String(), "telemetry delivery failed")
	}, "expected telemetry delivery failed log after post-TLS export timeout")

	ctx2, span2 := tracer.Start(t.Context(), "hang.shutdown")
	counter.Add(ctx2, 1)
	span2.End()

	startStop := time.Now()
	_ = rt.Shutdown(500 * time.Millisecond)
	if elapsed := time.Since(startStop); elapsed > 1200*time.Millisecond {
		t.Fatalf("Shutdown(500ms) hung on post-TLS collector stall: %v", elapsed)
	}
	if strings.Contains(logs.String(), endpoint) || strings.Contains(logs.String(), "127.0.0.1") {
		t.Fatalf("post-TLS stall leaked endpoint in logs: %s", logs.String())
	}
}

func TestStartFailureLeavesGlobalsUntouched(t *testing.T) {
	saveGlobals(t)
	_ = captureLogs(t)
	srv, caFile, _ := newTLSCollector(t, http.StatusOK)
	endpoint := strings.TrimPrefix(srv.URL, "https://")

	sentinelTP := tracenoop.NewTracerProvider()
	sentinelMP := metricnoop.NewMeterProvider()
	sentinelProp := propagation.Baggage{}
	otel.SetTracerProvider(sentinelTP)
	otel.SetMeterProvider(sentinelMP)
	otel.SetTextMapPropagator(sentinelProp)

	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	for _, tc := range []struct {
		name string
		ctx  context.Context
		cfg  telemetry.Config
	}{
		{
			name: "missing_ca_file",
			ctx:  t.Context(),
			cfg:  telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: filepath.Join(t.TempDir(), "missing.pem"), SampleRatio: 1},
		},
		{
			name: "canceled_exporter_init",
			ctx:  canceled,
			cfg:  telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt, err := telemetry.Start(tc.ctx, "invitations", tc.cfg)
			if !errors.Is(err, telemetry.ErrConfig) || rt != nil {
				t.Fatalf("Start() = (%v, %v), want (nil, ErrConfig)", rt, err)
			}
			if otel.GetTracerProvider() != sentinelTP {
				t.Fatalf("failed Start mutated global TracerProvider: %T", otel.GetTracerProvider())
			}
			if otel.GetMeterProvider() != sentinelMP {
				t.Fatalf("failed Start mutated global MeterProvider: %T", otel.GetMeterProvider())
			}
			if otel.GetTextMapPropagator() != sentinelProp {
				t.Fatalf("failed Start mutated global TextMapPropagator: %T", otel.GetTextMapPropagator())
			}
		})
	}

	t.Run("valid_start_installs_providers", func(t *testing.T) {
		rt, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
			Enabled:          true,
			Endpoint:         endpoint,
			CAFile:           caFile,
			SampleRatio:      1,
			ExportIntervalMs: 100,
		})
		if err != nil {
			t.Fatalf("Start(valid) = %v", err)
		}
		t.Cleanup(func() { _ = rt.Shutdown(2 * time.Second) })
		if otel.GetTracerProvider() == sentinelTP || otel.GetMeterProvider() == sentinelMP || otel.GetTextMapPropagator() == sentinelProp {
			t.Fatal("valid Start did not install global OTel providers")
		}
	})
}
