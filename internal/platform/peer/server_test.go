package peer

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zeromicro/go-zero/core/logx/logtest"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/baggage"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/runtime"
)

type captureStream struct {
	trailer metadata.MD
}

func (*captureStream) Method() string               { return "/example.Service/Read" }
func (*captureStream) SetHeader(metadata.MD) error  { return nil }
func (*captureStream) SendHeader(metadata.MD) error { return nil }
func (c *captureStream) SetTrailer(md metadata.MD) error {
	c.trailer = metadata.Join(c.trailer, md)
	return nil
}

func TestRuntimeRejectsInvalidSettingsBeforeStartup(t *testing.T) {
	c := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", MaxBytes: 256, MaxConcurrent: 1, TimeoutMillis: 1000}
	if _, err := NewServer("rpc", local.Config{}, func(*grpc.Server) {}); err == nil {
		t.Error("accepted missing configuration")
	}
	if _, err := NewServer("rpc", c, nil); err == nil {
		t.Error("accepted missing service registration")
	}
	if _, err := NewServer(" ", c, func(*grpc.Server) {}); err == nil {
		t.Error("accepted blank service name")
	}
	if _, err := NewServer("rpc", c, func(*grpc.Server) {}, nil); err == nil {
		t.Error("accepted nil server option")
	}
	if _, err := NewServer("rpc", c, func(*grpc.Server) {}, WithReadiness(nil)); err == nil {
		t.Error("accepted nil readiness probe")
	}
	if _, err := NewServer("rpc", c, func(*grpc.Server) {}, WithUnaryInterceptors(nil)); err == nil {
		t.Error("accepted nil unary interceptor")
	}
}

func TestServerReturnsAndLogsOnlyPublicStatus(t *testing.T) {
	const private = "private-request"
	logs := logtest.NewCollector(t)
	serve := unaryServer(1, time.Second, nil, nil, nil)
	info := &grpc.UnaryServerInfo{FullMethod: "/example.Service/Read"}
	for _, tc := range []struct {
		want   codes.Code
		handle grpc.UnaryHandler
	}{
		{codes.Internal, func(context.Context, any) (any, error) { panic(private) }},
		{codes.InvalidArgument, func(context.Context, any) (any, error) {
			return private, status.Error(codes.InvalidArgument, private)
		}},
		{codes.Unknown, func(context.Context, any) (any, error) { return private, errors.New(private) }},
		{codes.OK, func(ctx context.Context, _ any) (any, error) {
			ObserveAccess(ctx, local.CallerService, local.AccessAllowed)
			ObserveAccess(ctx, local.CallerKind(private), local.AccessReason(private))
			return private, nil
		}},
	} {
		logs.Reset()
		reply, err := serve(t.Context(), private, info, tc.handle)
		if status.Code(err) != tc.want || err != nil && (reply != nil || strings.Contains(err.Error(), private)) {
			t.Fatalf("want safe %s, got reply %v, error %v", tc.want, reply, err)
		}
		if err == nil && reply != private {
			t.Errorf("successful reply changed: %v", reply)
		}
		var event struct{ Method, Code string }
		if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
			t.Fatalf("want one event: %v", err)
		}
		if strings.Contains(logs.String(), private) || strings.Contains(logs.String(), "access_reason") ||
			strings.Contains(logs.String(), "caller_kind") || event.Method != info.FullMethod || event.Code != tc.want.String() {
			t.Errorf("unexpected event: %s", logs.String())
		}
	}
}

func TestServerHoldsCapacityUntilExpiredHandlerExits(t *testing.T) {
	logtest.Discard(t)
	synctest.Test(t, func(t *testing.T) {
		draining := make(chan struct{})
		serve := unaryServer(1, time.Second, draining, nil, nil)
		info := &grpc.UnaryServerInfo{FullMethod: "/example.Service/Read"}
		expired := make(chan struct{})
		release := make(chan struct{})
		result := make(chan error, 1)
		lateStream := &captureStream{}
		go func() {
			_, err := serve(grpc.NewContextWithServerTransportStream(t.Context(), lateStream), nil, info, func(ctx context.Context, _ any) (any, error) {
				<-ctx.Done()
				close(expired)
				<-release
				return "late", nil
			})
			result <- err
		}()
		<-expired
		synctest.Wait()
		if len(result) != 0 {
			t.Error("returned while handler was still running")
		}
		check := func(ctx context.Context, want codes.Code, wantUncommitted bool) {
			t.Helper()
			stream := &captureStream{}
			_, err := serve(grpc.NewContextWithServerTransportStream(ctx, stream), nil, info, func(context.Context, any) (any, error) {
				if want != codes.OK {
					t.Errorf("unexpected admission, want %s", want)
				}
				return nil, nil
			})
			if status.Code(err) != want {
				t.Errorf("got %v, want %s", err, want)
			}
			gotUncommitted := len(stream.trailer.Get("write-outcome")) == 1 && stream.trailer.Get("write-outcome")[0] == "uncommitted"
			if gotUncommitted != wantUncommitted {
				t.Errorf("%s uncommitted trailer = %t, want %t (trailer=%v)", want, gotUncommitted, wantUncommitted, stream.trailer)
			}
		}
		check(t.Context(), codes.ResourceExhausted, true)
		close(release)
		if err := <-result; status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("got %v for late reply", err)
		}
		if len(lateStream.trailer.Get("write-outcome")) != 0 {
			t.Errorf("late handler expiry unexpectedly set uncommitted trailer: %v", lateStream.trailer)
		}
		check(t.Context(), codes.OK, false)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		check(ctx, codes.Canceled, false)
		close(draining)
		check(t.Context(), codes.Unavailable, true)
	})
}

func TestUnaryServerFailsClosedWhenTLSIdentityMissing(t *testing.T) {
	logs := logtest.NewCollector(t)
	serve := unaryServer(1, time.Second, nil, nil, []string{"portal.test"})
	info := &grpc.UnaryServerInfo{FullMethod: "/example.Service/Write"}
	called := false
	reply, err := serve(t.Context(), nil, info, func(context.Context, any) (any, error) {
		called = true
		return "ok", nil
	})
	if called || reply != nil || status.Code(err) != codes.PermissionDenied {
		t.Fatalf("missing TLS peer admitted: called=%t reply=%v err=%v", called, reply, err)
	}
	if !strings.Contains(logs.String(), `"caller_kind":"service"`) || !strings.Contains(logs.String(), `"access_reason":"peer_denied"`) {
		t.Fatalf("expected peer_denied log, got %s", logs.String())
	}
}

func TestRPCTracingPropagatesOnlyTraceparentAndDropsPeerIP(t *testing.T) {
	const private = "private-baggage-marker"
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	logtest.Discard(t)

	const parentTrace = "0123456789abcdef0123456789abcdef"
	incoming := metadata.NewIncomingContext(t.Context(), metadata.Pairs(
		"traceparent", "00-"+parentTrace+"-0123456789abcdef-01",
		"baggage", "k="+private,
		"authorization", "Bearer "+private,
	))
	var gotTrace string
	downstreamLis, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	downstream := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		if vals := md.Get("traceparent"); len(vals) == 1 {
			gotTrace = vals[0]
		}
		if len(md.Get("baggage")) != 0 {
			t.Errorf("client forwarded baggage: %v", md.Get("baggage"))
		}
		return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
	}))
	healthpb.RegisterHealthServer(downstream, &healthpb.UnimplementedHealthServer{})
	downstreamDone := make(chan error, 1)
	go func() { downstreamDone <- downstream.Serve(downstreamLis) }()
	t.Cleanup(func() {
		downstream.Stop()
		if err := <-downstreamDone; err != nil {
			t.Error(err)
		}
	})
	conn, err := rpcclient.ConnectLocal("catalog",
		rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1500, MaxBytes: 4096},
		rpcclient.Target{Target: downstreamLis.Addr().String(), TimeoutMillis: 500},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	serve := unaryServer(1, time.Second, nil, nil, nil)
	info := &grpc.UnaryServerInfo{FullMethod: "/rates.v1.RatesService/GetRate"}
	var gotBaggage string
	if _, err := serve(incoming, nil, info, func(ctx context.Context, _ any) (any, error) {
		gotBaggage = baggage.FromContext(ctx).String()
		ObserveAccess(ctx, local.CallerService, local.AccessAllowed)
		return healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	}); err != nil {
		t.Fatal(err)
	}
	if gotBaggage != "" {
		t.Fatalf("server extracted baggage: %q", gotBaggage)
	}
	if !strings.Contains(gotTrace, parentTrace) {
		t.Fatalf("client did not propagate parent trace %s: got %q", parentTrace, gotTrace)
	}
	spans := recorder.Ended()
	if len(spans) != 2 {
		t.Fatalf("got %d spans, want 2 (client + server)", len(spans))
	}
	for _, span := range spans {
		if span.SpanContext().TraceID().String() != parentTrace {
			t.Errorf("span %s trace = %s, want %s", span.Name(), span.SpanContext().TraceID(), parentTrace)
		}
		for _, kv := range span.Attributes() {
			k, v := string(kv.Key), kv.Value.String()
			if strings.HasPrefix(k, "net.peer.") || strings.Contains(v, private) {
				t.Errorf("unsafe span attribute %s=%s", k, v)
			}
		}
	}
}

func TestObserveOperationRecordsSafeLogSpanAndMetric(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	prevTP := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetMeterProvider(prevMP)
		if err := tp.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
		if err := mp.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})

	logs := logtest.NewCollector(t)
	serve := unaryServer(1, time.Second, nil, nil, nil)
	info := &grpc.UnaryServerInfo{FullMethod: "/invitations.v1.InvitationsService/CreateInvitation"}
	const opRef = "0123456789abcdef"

	if _, err := serve(t.Context(), nil, info, func(ctx context.Context, _ any) (any, error) {
		ObserveAccess(ctx, local.CallerDelegated, local.AccessAllowed)
		ObserveOperation(ctx, opRef, "")
		ObserveOperation(ctx, "", local.OutcomeReplayed)
		return "ok", nil
	}); err != nil {
		t.Fatal(err)
	}
	var event struct {
		Content      string `json:"content"`
		Method       string `json:"method"`
		Code         string `json:"code"`
		CallerKind   string `json:"caller_kind"`
		AccessReason string `json:"access_reason"`
		OpRef        string `json:"op_ref"`
		OpOutcome    string `json:"op_outcome"`
	}
	if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
		t.Fatalf("parse rpc log: %v (%s)", err, logs.String())
	}
	if event.Content != "rpc" || event.Method != info.FullMethod || event.Code != codes.OK.String() ||
		event.CallerKind != "delegated" || event.AccessReason != "allowed" ||
		event.OpRef != opRef || event.OpOutcome != "replayed" {
		t.Fatalf("unexpected rpc operation event: %+v", event)
	}
	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want 1", len(spans))
	}
	attrs := map[string]string{}
	for _, kv := range spans[0].Attributes() {
		attrs[string(kv.Key)] = kv.Value.String()
	}
	if attrs["operation.ref"] != opRef || attrs["operation.outcome"] != "replayed" {
		t.Fatalf("missing operation span attributes: %+v", attrs)
	}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	var foundOutcome int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "idempotency_outcomes_total" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				svcAttr, _ := dp.Attributes.Value("rpc.service")
				methodAttr, _ := dp.Attributes.Value("rpc.method")
				outAttr, _ := dp.Attributes.Value("op_outcome")
				if svcAttr.AsString() == "invitations.v1.InvitationsService" &&
					methodAttr.AsString() == "CreateInvitation" &&
					outAttr.AsString() == "replayed" {
					foundOutcome += dp.Value
				}
			}
		}
	}
	if foundOutcome != 1 {
		t.Fatalf("idempotency_outcomes_total for RPC = %d, want 1", foundOutcome)
	}

	logs.Reset()
	recorder.Reset()
	if _, err := serve(t.Context(), nil, info, func(ctx context.Context, _ any) (any, error) {
		ObserveOperation(ctx, opRef, local.OutcomeCreated)
		ObserveOperation(ctx, "invalid-secret-key", local.OperationOutcome("invalid-outcome"))
		return "ok", nil
	}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String(), "op_ref") || strings.Contains(logs.String(), "op_outcome") ||
		strings.Contains(logs.String(), "invalid-secret-key") || strings.Contains(logs.String(), "invalid-outcome") {
		t.Fatalf("invalid operation fields leaked into rpc log: %s", logs.String())
	}
}

func TestRPCTraceparentMetadataBoundaries(t *testing.T) {
	const (
		firstTrace  = "4bf92f3577b34da6a3ce929d0e0e4736"
		secondTrace = "11111111111111111111111111111111"
		futureTrace = "22222222222222222222222222222222"
		badVerTrace = "33333333333333333333333333333333"
		spanHex     = "0123456789abcdef"
	)

	t.Run("extractUsesFirstValuePreservesVersionsAndDropsTracestateAndBaggage", func(t *testing.T) {
		baseCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(
			"traceparent", "00-"+firstTrace+"-"+spanHex+"-01",
			"traceparent", "00-"+secondTrace+"-00f067aa0ba902b8-01",
			"tracestate", "vendor=secret",
			"baggage", "k=secret",
		))
		got := extractTraceContext(baseCtx)
		sc := trace.SpanContextFromContext(got)
		if !sc.IsValid() || sc.TraceID().String() != firstTrace || sc.SpanID().String() != spanHex {
			t.Fatalf("extracted span context = %+v, want trace %s", sc, firstTrace)
		}
		if sc.TraceState().Len() != 0 {
			t.Fatalf("extracted tracestate: %s", sc.TraceState())
		}
		if b := baggage.FromContext(got).String(); b != "" {
			t.Fatalf("extracted baggage: %q", b)
		}
		if trace.SpanContextFromContext(baseCtx).IsValid() {
			t.Fatal("mutated base incoming context")
		}

		futureCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(
			"traceparent", "01-"+futureTrace+"-"+spanHex+"-01-extra",
		))
		if sc := trace.SpanContextFromContext(extractTraceContext(futureCtx)); !sc.IsValid() || sc.TraceID().String() != futureTrace {
			t.Fatalf("future version extracted %+v, want trace %s", sc, futureTrace)
		}

		badVerCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(
			"traceparent", "ff-"+badVerTrace+"-"+spanHex+"-01",
		))
		if sc := trace.SpanContextFromContext(extractTraceContext(badVerCtx)); sc.IsValid() {
			t.Fatalf("accepted forbidden version ff: %+v", sc)
		}

		malformedCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(
			"traceparent", "not-a-traceparent",
		))
		if sc := trace.SpanContextFromContext(extractTraceContext(malformedCtx)); sc.IsValid() {
			t.Fatalf("accepted malformed traceparent: %+v", sc)
		}

		if sc := trace.SpanContextFromContext(extractTraceContext(t.Context())); sc.IsValid() {
			t.Fatalf("extracted span without incoming metadata: %+v", sc)
		}
		noTraceMD := metadata.NewIncomingContext(t.Context(), metadata.Pairs("x-other", "value"))
		if sc := trace.SpanContextFromContext(extractTraceContext(noTraceMD)); sc.IsValid() {
			t.Fatalf("extracted span without traceparent metadata: %+v", sc)
		}
	})

	t.Run("serverAndClientEndSpansWithErrorStatus", func(t *testing.T) {
		recorder := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
		prev := otel.GetTracerProvider()
		otel.SetTracerProvider(tp)
		t.Cleanup(func() {
			otel.SetTracerProvider(prev)
			if err := tp.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		})
		logtest.Discard(t)

		lis, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv := grpc.NewServer(grpc.UnaryInterceptor(unaryServer(1, time.Second, nil, nil, nil)))
		healthpb.RegisterHealthServer(srv, unavailableHealth{})
		done := make(chan error, 1)
		go func() { done <- srv.Serve(lis) }()
		t.Cleanup(func() {
			srv.Stop()
			if err := <-done; err != nil {
				t.Error(err)
			}
		})
		conn, err := rpcclient.ConnectLocal("catalog",
			rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1500, MaxBytes: 4096},
			rpcclient.Target{Target: lis.Addr().String(), TimeoutMillis: 500},
		)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()

		_, err = healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("err = %v, want Unavailable", err)
		}
		spans := recorder.Ended()
		if len(spans) != 2 {
			t.Fatalf("ended spans = %d, want 2", len(spans))
		}
		for _, sp := range spans {
			if sp.Status().Code != otelcodes.Error || sp.Status().Description != codes.Unavailable.String() {
				t.Errorf("span %s status = %+v, want Error/%s", sp.Name(), sp.Status(), codes.Unavailable)
			}
		}
	})
}

type unavailableHealth struct {
	healthpb.UnimplementedHealthServer
}

func (unavailableHealth) Check(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	return nil, status.Error(codes.Unavailable, "downstream unavailable")
}

type workService interface {
	Run(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error)
}

type workHandler func(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error)

func (fn workHandler) Run(ctx context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	return fn(ctx, req)
}

const workRunFullMethod = "/test.v1.Work/Run"

var workServiceDesc = grpc.ServiceDesc{
	ServiceName: "test.v1.Work",
	HandlerType: (*workService)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "Run",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				in := new(healthpb.HealthCheckRequest)
				if err := dec(in); err != nil {
					return nil, err
				}
				svc, ok := srv.(workService)
				if !ok {
					return nil, status.Error(codes.Internal, "invalid handler")
				}
				if interceptor == nil {
					return svc.Run(ctx, in)
				}
				info := &grpc.UnaryServerInfo{Server: srv, FullMethod: workRunFullMethod}
				return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
					msg, ok := req.(*healthpb.HealthCheckRequest)
					if !ok {
						return nil, status.Error(codes.Internal, "invalid request")
					}
					return svc.Run(ctx, msg)
				})
			},
		},
	},
}

func freeTestAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func waitServerReady(t *testing.T, conn *grpc.ClientConn) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
		ok := rpcclient.Ready(ctx, conn)
		cancel()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("peer server did not become ready")
		}
		time.Sleep(15 * time.Millisecond)
	}
}

type failingListener struct {
	addr   net.Addr
	closed atomic.Bool
}

func (*failingListener) Accept() (net.Conn, error) {
	return nil, errors.New("accept boom")
}

func (l *failingListener) Close() error {
	l.closed.Store(true)
	return nil
}

func (l *failingListener) Addr() net.Addr {
	return l.addr
}

type countingSpanProcessor struct {
	mu     sync.Mutex
	starts map[trace.SpanID]int
	ends   map[trace.SpanID]int
}

func newCountingSpanProcessor() *countingSpanProcessor {
	return &countingSpanProcessor{
		starts: make(map[trace.SpanID]int),
		ends:   make(map[trace.SpanID]int),
	}
}

func (p *countingSpanProcessor) OnStart(_ context.Context, s sdktrace.ReadWriteSpan) {
	p.mu.Lock()
	p.starts[s.SpanContext().SpanID()]++
	p.mu.Unlock()
}

func (p *countingSpanProcessor) OnEnd(s sdktrace.ReadOnlySpan) {
	p.mu.Lock()
	p.ends[s.SpanContext().SpanID()]++
	p.mu.Unlock()
}

func (*countingSpanProcessor) Shutdown(context.Context) error   { return nil }
func (*countingSpanProcessor) ForceFlush(context.Context) error { return nil }

func TestValidFullMethod(t *testing.T) {
	for _, valid := range []string{
		"/svc/Write",
		"/grpc.health.v1.Health/Check",
		"/rates.v1.RatesService/GetRate",
		"/pkg.v1.My_Svc/Op_2",
		"/my-pkg.v1.my-svc/get-item",
	} {
		if !ValidFullMethod(valid) {
			t.Errorf("ValidFullMethod(%q) = false, want true", valid)
		}
	}
	for _, invalid := range []string{
		"",
		"relative",
		"/",
		"//",
		"/svc",
		"/svc/",
		"//Op",
		"/a/b/c",
		" /svc/Op",
		"/svc/Op ",
		"/svc /Op",
		"/svc/O p",
		"/svc/Op\n",
		"/.svc/Op",
		"/svc./Op",
		"/svc..v1/Op",
		"/svc/Op.v1",
		"/svc/Op?x=1",
	} {
		if ValidFullMethod(invalid) {
			t.Errorf("ValidFullMethod(%q) = true, want false", invalid)
		}
		if _, err := ServiceOnlyInterceptor([]string{"worker.test"}, []string{invalid}); err == nil {
			t.Errorf("ServiceOnlyInterceptor accepted invalid method %q", invalid)
		}
	}
}

func TestServerLifecycleAndErrors(t *testing.T) {
	logtest.Discard(t)

	var nilServer *Server
	nilServer.Stop()
	if err := nilServer.Serve(t.Context()); err == nil {
		t.Fatal("nil server accepted Serve")
	}
	var zeroServer Server
	zeroServer.Stop()
	if err := zeroServer.Serve(t.Context()); err == nil {
		t.Fatal("zero server accepted Serve")
	}

	t.Run("occupiedPort", func(t *testing.T) {
		occupied, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer occupied.Close()
		s, err := NewServer("occupied", local.Config{
			Profile: "local", ListenOn: occupied.Addr().String(),
			TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
		}, func(*grpc.Server) {})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Stop()
		if err := s.Serve(t.Context()); !errors.Is(err, ErrListen) {
			t.Fatalf("Serve on occupied port = %v, want ErrListen", err)
		}
	})

	t.Run("serveErrorDoesNotDeadlock", func(t *testing.T) {
		addr := freeTestAddr(t)
		s, err := NewServer("failserve", local.Config{
			Profile: "local", ListenOn: addr,
			TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
		}, func(*grpc.Server) {})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Stop()
		fl := &failingListener{addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}}
		done := make(chan error, 1)
		go func() { done <- s.serveWithListener(t.Context(), fl) }()
		select {
		case err := <-done:
			if !errors.Is(err, ErrServe) {
				t.Fatalf("serveWithListener = %v, want ErrServe", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("serveWithListener deadlocked on Serve error")
		}
		if !fl.closed.Load() {
			t.Fatal("failing listener was not closed")
		}
	})

	t.Run("startupInterrupted", func(t *testing.T) {
		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		s1, err := NewServer("canceled", local.Config{
			Profile: "local", ListenOn: freeTestAddr(t),
			TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
		}, func(*grpc.Server) {})
		if err != nil {
			t.Fatal(err)
		}
		if err := s1.Serve(canceledCtx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Serve with canceled startup = %v, want context.Canceled", err)
		}

		expiredCtx, expire := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer expire()
		s2, err := NewServer("expired", local.Config{
			Profile: "local", ListenOn: freeTestAddr(t),
			TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
		}, func(*grpc.Server) {})
		if err != nil {
			t.Fatal(err)
		}
		if err := s2.Serve(expiredCtx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Serve with expired startup = %v, want context.DeadlineExceeded", err)
		}

		midCtx, cancelMid := context.WithCancel(t.Context())
		lis, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		s3, err := NewServer("midcancel", local.Config{
			Profile: "local", ListenOn: lis.Addr().String(),
			TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
		}, func(*grpc.Server) {
			cancelMid()
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := s3.serveWithListener(midCtx, lis); !errors.Is(err, context.Canceled) {
			t.Fatalf("Serve canceled during register = %v, want context.Canceled", err)
		}
		if _, err := lis.Accept(); err == nil {
			t.Fatal("listener remained open after startup interruption")
		}
	})

	t.Run("stopBeforeServeAndConcurrentStop", func(t *testing.T) {
		pre, err := NewServer("prestop", local.Config{
			Profile: "local", ListenOn: freeTestAddr(t),
			TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
		}, func(*grpc.Server) {})
		if err != nil {
			t.Fatal(err)
		}
		pre.Stop()
		if err := pre.Serve(t.Context()); err != nil {
			t.Fatalf("Serve after Stop = %v, want nil", err)
		}
		if err := pre.Serve(t.Context()); err == nil {
			t.Fatal("second Serve succeeded")
		}

		addr := freeTestAddr(t)
		srv, err := NewServer("concurrent", local.Config{
			Profile: "local", ListenOn: addr,
			TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
		}, func(*grpc.Server) {})
		if err != nil {
			t.Fatal(err)
		}
		serveDone := make(chan error, 1)
		go func() { serveDone <- srv.Serve(t.Context()) }()
		conn, err := rpcclient.ConnectLocal("concurrent",
			rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1500, MaxBytes: 4096},
			rpcclient.Target{Target: addr, TimeoutMillis: 500},
		)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		waitServerReady(t, conn)

		var wg sync.WaitGroup
		for range 8 {
			wg.Go(srv.Stop)
		}
		wg.Wait()
		select {
		case err := <-serveDone:
			if err != nil {
				t.Fatalf("Serve after concurrent Stop = %v, want nil", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Serve did not exit after concurrent Stop")
		}
	})
}

func TestServerDrainPreservesInFlightAndRefusesNew(t *testing.T) {
	logtest.Discard(t)
	addr := freeTestAddr(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	var probeCalls atomic.Int32

	srv, err := NewServer("drain", local.Config{
		Profile: "local", ListenOn: addr,
		TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 2,
	}, func(g *grpc.Server) {
		g.RegisterService(&workServiceDesc, workHandler(func(_ context.Context, _ *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
			close(entered)
			<-release
			return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
		}))
	}, WithReadiness(func(context.Context) bool {
		probeCalls.Add(1)
		return true
	}))
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(t.Context()) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-serveDone; err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(unblock)

	conn, err := rpcclient.ConnectLocal("drain",
		rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 4096},
		rpcclient.Target{Target: addr, TimeoutMillis: 1500},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	waitServerReady(t, conn)

	type callResult struct {
		resp *healthpb.HealthCheckResponse
		err  error
	}
	inFlight := make(chan callResult, 1)
	go func() {
		out := new(healthpb.HealthCheckResponse)
		err := conn.Invoke(t.Context(), workRunFullMethod, &healthpb.HealthCheckRequest{}, out)
		inFlight <- callResult{out, err}
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight RPC did not enter handler")
	}

	beforeDrainProbes := probeCalls.Load()
	srv.beginDrain()

	var trailer metadata.MD
	err = conn.Invoke(t.Context(), workRunFullMethod, &healthpb.HealthCheckRequest{}, new(healthpb.HealthCheckResponse), grpc.Trailer(&trailer))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("new RPC during drain = %v, want Unavailable", err)
	}
	if vals := trailer.Get("write-outcome"); len(vals) != 1 || vals[0] != "uncommitted" {
		t.Fatalf("drain refusal trailer = %v, want write-outcome=uncommitted", trailer)
	}
	var healthTrailer metadata.MD
	if _, err := healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{}, grpc.Trailer(&healthTrailer)); status.Code(err) != codes.Unavailable {
		t.Fatalf("Health/Check during drain = %v, want Unavailable", err)
	}
	if vals := healthTrailer.Get("write-outcome"); len(vals) != 1 || vals[0] != "uncommitted" {
		t.Fatalf("Health/Check drain trailer = %v, want write-outcome=uncommitted", healthTrailer)
	}
	if probeCalls.Load() != beforeDrainProbes {
		t.Fatalf("readiness probe ran during drain: before=%d after=%d", beforeDrainProbes, probeCalls.Load())
	}

	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		srv.Stop()
	}()
	time.Sleep(50 * time.Millisecond)
	select {
	case <-stopDone:
		t.Fatal("Stop returned while in-flight RPC was still running")
	default:
	}

	unblock()
	res := <-inFlight
	if res.err != nil || res.resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("in-flight RPC lost result during shutdown: resp=%v err=%v", res.resp, res.err)
	}
	select {
	case <-stopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not finish after in-flight RPC completed")
	}
}

func TestServerBoundsIncompleteRequestRead(t *testing.T) {
	logtest.Discard(t)
	addr := freeTestAddr(t)
	srv, err := NewServer("slowread", local.Config{
		Profile: "local", ListenOn: addr,
		TimeoutMillis: 250, MaxBytes: 4096, MaxConcurrent: 2,
	}, func(*grpc.Server) {})
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(t.Context()) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-serveDone; err != nil {
			t.Error(err)
		}
	})

	conn, err := rpcclient.ConnectLocal("slowread",
		rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1500, MaxBytes: 4096},
		rpcclient.Target{Target: addr, TimeoutMillis: 500},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	waitServerReady(t, conn)

	raw, err := net.DialTimeout("tcp4", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if err := raw.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(raw, http2.ClientPreface); err != nil {
		t.Fatal(err)
	}
	framer := http2.NewFramer(raw, raw)
	if err := framer.WriteSettings(); err != nil {
		t.Fatal(err)
	}
	var hdr bytes.Buffer
	enc := hpack.NewEncoder(&hdr)
	for _, hf := range []hpack.HeaderField{
		{Name: ":method", Value: "POST"},
		{Name: ":scheme", Value: "http"},
		{Name: ":path", Value: healthpb.Health_Check_FullMethodName},
		{Name: ":authority", Value: "127.0.0.1"},
		{Name: "content-type", Value: "application/grpc"},
		{Name: "te", Value: "trailers"},
	} {
		if err := enc.WriteField(hf); err != nil {
			t.Fatal(err)
		}
	}
	if err := framer.WriteHeaders(http2.HeadersFrameParam{
		StreamID:      1,
		BlockFragment: hdr.Bytes(),
		EndHeaders:    true,
		EndStream:     false,
	}); err != nil {
		t.Fatal(err)
	}
	partial := make([]byte, 9)
	binary.BigEndian.PutUint32(partial[1:5], 128)
	copy(partial[5:], "abcd")
	if err := framer.WriteData(1, false, partial); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	terminated := false
	for !terminated {
		frame, err := framer.ReadFrame()
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
				terminated = true
				break
			}
			t.Fatalf("incomplete request read was not terminated by server before deadline (%v): %v", time.Since(start), err)
		}
		switch f := frame.(type) {
		case *http2.SettingsFrame:
			if !f.IsAck() {
				_ = framer.WriteSettingsAck()
			}
		case *http2.RSTStreamFrame:
			if f.StreamID == 1 {
				terminated = true
			}
		case *http2.HeadersFrame:
			if f.StreamID == 1 && f.StreamEnded() {
				terminated = true
			}
		case *http2.GoAwayFrame:
			terminated = true
		}
	}
	if !terminated {
		t.Fatal("incomplete request read did not terminate")
	}
	if elapsed := time.Since(start); elapsed < 150*time.Millisecond || elapsed > 1500*time.Millisecond {
		t.Fatalf("incomplete request terminated after %v, want bounded near 250ms timeout", elapsed)
	}
	if !rpcclient.Ready(t.Context(), conn) {
		t.Fatal("server stopped serving healthy requests after incomplete request timeout")
	}
}

func TestServerReadinessAndMethodContracts(t *testing.T) {
	logtest.Discard(t)
	dir := certificates(t, time.Now())
	addr := freeTestAddr(t)

	var readyA, readyB atomic.Bool
	readyA.Store(true)
	readyB.Store(true)
	var callsA, callsB atomic.Int32

	serviceOnly, err := ServiceOnlyInterceptor([]string{"quotes.test"}, []string{
		healthpb.Health_Check_FullMethodName,
		workRunFullMethod,
	})
	if err != nil {
		t.Fatal(err)
	}
	var drainDuringProbe atomic.Bool
	var srv *Server
	srv, err = NewTLSServer("contracts", local.Server{
		ListenOn: addr, TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 4000,
	}, TLS{
		CAFile:   filepath.Join(dir, "ca.pem"),
		CertFile: filepath.Join(dir, "server.pem"),
		KeyFile:  filepath.Join(dir, "server.key"),
	}, []string{"quotes.test"}, func(g *grpc.Server) {
		g.RegisterService(&workServiceDesc, workHandler(func(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
			return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
		}))
	}, WithUnaryInterceptors(serviceOnly), WithReadiness(func(context.Context) bool {
		callsA.Add(1)
		if drainDuringProbe.Load() {
			srv.beginDrain()
		}
		return readyA.Load()
	}), WithReadiness(func(context.Context) bool {
		callsB.Add(1)
		return readyB.Load()
	}))
	if err != nil {
		t.Fatal(err)
	}

	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(t.Context()) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-serveDone; err != nil {
			t.Error(err)
		}
	})

	conn, err := rpcclient.ConnectTLS("contracts",
		rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 2500, MaxBytes: 4096},
		rpcclient.Target{Target: addr, TimeoutMillis: 1000},
		TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, "quotes.test.pem"),
			KeyFile:  filepath.Join(dir, "quotes.test.key"),
		},
		"server.test",
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	waitServerReady(t, conn)

	hc := healthpb.NewHealthClient(conn)

	readyA.Store(false)
	bBefore := callsB.Load()
	resp, err := hc.Check(t.Context(), &healthpb.HealthCheckRequest{})
	if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("degraded A Check = (%v, %v), want NOT_SERVING", resp, err)
	}
	if callsB.Load() != bBefore {
		t.Fatalf("second readiness probe ran after first returned false: before=%d after=%d", bBefore, callsB.Load())
	}

	readyA.Store(true)
	readyB.Store(false)
	resp, err = hc.Check(t.Context(), &healthpb.HealthCheckRequest{})
	if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("degraded B Check = (%v, %v), want NOT_SERVING", resp, err)
	}

	readyB.Store(true)
	resp, err = hc.Check(t.Context(), &healthpb.HealthCheckRequest{})
	if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("recovered Check = (%v, %v), want SERVING", resp, err)
	}

	aBefore := callsA.Load()
	authCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer secret"))
	if _, err := hc.Check(authCtx, &healthpb.HealthCheckRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("Check with forbidden authorization header = %v, want Unauthenticated", err)
	}
	if callsA.Load() != aBefore {
		t.Fatal("readiness probe ran for unauthorized caller")
	}

	if _, err := hc.List(t.Context(), &healthpb.HealthListRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("Health/List = %v, want PermissionDenied", err)
	}

	stream, err := hc.Watch(t.Context(), &healthpb.HealthCheckRequest{})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("Health/Watch = %v, want Unimplemented", err)
	}

	if err := conn.Invoke(t.Context(), "/unknown.v1.Ghost/Call", &healthpb.HealthCheckRequest{}, new(healthpb.HealthCheckResponse)); status.Code(err) != codes.Unimplemented {
		t.Fatalf("unknown method = %v, want Unimplemented", err)
	}

	out := new(healthpb.HealthCheckResponse)
	if err := conn.Invoke(t.Context(), workRunFullMethod, &healthpb.HealthCheckRequest{}, out); err != nil || out.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("registered method = (%v, %v), want SERVING", out, err)
	}

	t.Run("drainDuringFirstProbe", func(t *testing.T) {
		bBefore := callsB.Load()
		drainDuringProbe.Store(true)
		resp, err := hc.Check(t.Context(), &healthpb.HealthCheckRequest{})
		if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
			t.Errorf("health during drain = (%v, %v), want NOT_SERVING", resp, err)
		}
		if callsB.Load() != bBefore {
			t.Error("second readiness probe ran after drain began")
		}
	})

	t.Run("unprotectedListDisabledAndDirectCheckContextErrors", func(t *testing.T) {
		localAddr := freeTestAddr(t)
		localSrv, err := NewServer("localhealth", local.Config{
			Profile: "local", ListenOn: localAddr,
			TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
		}, func(*grpc.Server) {}, WithReadiness(func(context.Context) bool { return false }))
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- localSrv.Serve(t.Context()) }()
		t.Cleanup(func() {
			localSrv.Stop()
			if err := <-done; err != nil {
				t.Error(err)
			}
		})
		localConn, err := rpcclient.ConnectLocal("localhealth",
			rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1500, MaxBytes: 4096},
			rpcclient.Target{Target: localAddr, TimeoutMillis: 1000},
		)
		if err != nil {
			t.Fatal(err)
		}
		defer localConn.Close()
		localHC := healthpb.NewHealthClient(localConn)
		for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(15 * time.Millisecond) {
			resp, err := localHC.Check(t.Context(), &healthpb.HealthCheckRequest{})
			if err == nil && resp.GetStatus() == healthpb.HealthCheckResponse_NOT_SERVING {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("degraded local Health/Check = (%v, %v), want NOT_SERVING", resp, err)
			}
		}
		if _, err := localHC.List(t.Context(), &healthpb.HealthListRequest{}); status.Code(err) != codes.Unimplemented {
			t.Fatalf("unprotected Health/List = %v, want Unimplemented", err)
		}

		base := health.NewServer()
		base.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
		var directCalls atomic.Int32
		rhs := &readinessHealthServer{
			base: base,
			ready: []func(context.Context) bool{
				func(ctx context.Context) bool {
					directCalls.Add(1)
					<-ctx.Done()
					return false
				},
			},
		}
		cancelCtx, cancel := context.WithCancel(t.Context())
		go func() {
			time.Sleep(10 * time.Millisecond)
			cancel()
		}()
		if _, err := rhs.Check(cancelCtx, &healthpb.HealthCheckRequest{}); status.Code(err) != codes.Canceled {
			t.Fatalf("canceled readiness Check = %v, want Canceled", err)
		}
		deadlineCtx, expire := context.WithTimeout(t.Context(), 15*time.Millisecond)
		defer expire()
		if _, err := rhs.Check(deadlineCtx, &healthpb.HealthCheckRequest{}); status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("timed-out readiness Check = %v, want DeadlineExceeded", err)
		}

		rhs.ready[0] = func(context.Context) bool {
			directCalls.Add(1)
			base.Shutdown()
			return true
		}
		resp, err := rhs.Check(t.Context(), &healthpb.HealthCheckRequest{})
		if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
			t.Fatalf("drain during last probe = (%v, %v), want NOT_SERVING", resp, err)
		}
		beforeShutdown := directCalls.Load()
		resp, err = rhs.Check(t.Context(), &healthpb.HealthCheckRequest{})
		if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
			t.Fatalf("shutdown base Check = (%v, %v), want NOT_SERVING", resp, err)
		}
		if directCalls.Load() != beforeShutdown {
			t.Fatal("readiness probe invoked after health server Shutdown")
		}
	})
}

func TestServerMaxConcurrentStreamsAndOverload(t *testing.T) {
	logtest.Discard(t)
	addr := freeTestAddr(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	var calls atomic.Int32

	srv, err := NewServer("overload", local.Config{
		Profile: "local", ListenOn: addr,
		TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 1,
	}, func(g *grpc.Server) {
		g.RegisterService(&workServiceDesc, workHandler(func(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
			if calls.Add(1) == 1 {
				close(entered)
				<-release
			}
			return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
		}))
	})
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(t.Context()) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-serveDone; err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(unblock)

	conn, err := rpcclient.ConnectLocal("overload",
		rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 4096},
		rpcclient.Target{Target: addr, TimeoutMillis: 1500},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	waitServerReady(t, conn)

	firstDone := make(chan error, 1)
	go func() {
		firstDone <- conn.Invoke(t.Context(), workRunFullMethod, &healthpb.HealthCheckRequest{}, new(healthpb.HealthCheckResponse))
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first RPC did not enter handler")
	}

	var trailer metadata.MD
	err = conn.Invoke(t.Context(), workRunFullMethod, &healthpb.HealthCheckRequest{}, new(healthpb.HealthCheckResponse), grpc.Trailer(&trailer))
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("second concurrent RPC = %v, want ResourceExhausted", err)
	}
	if vals := trailer.Get("write-outcome"); len(vals) != 1 || vals[0] != "uncommitted" {
		t.Fatalf("overload trailer = %v, want write-outcome=uncommitted", trailer)
	}

	unblock()
	if err := <-firstDone; err != nil {
		t.Fatalf("first RPC = %v, want nil", err)
	}
	if err := conn.Invoke(t.Context(), workRunFullMethod, &healthpb.HealthCheckRequest{}, new(healthpb.HealthCheckResponse)); err != nil {
		t.Fatalf("third RPC after slot release = %v, want nil", err)
	}
}

func TestServerEnforcesMaxConcurrentStreamsAndHeaderLimit(t *testing.T) {
	logtest.Discard(t)
	addr := freeTestAddr(t)
	var calls atomic.Int32

	srv, err := NewServer("limits", local.Config{
		Profile: "local", ListenOn: addr,
		TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 3,
	}, func(g *grpc.Server) {
		g.RegisterService(&workServiceDesc, workHandler(func(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
			calls.Add(1)
			return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
		}))
	})
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(t.Context()) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-serveDone; err != nil {
			t.Error(err)
		}
	})

	conn, err := rpcclient.ConnectLocal("limits",
		rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 4096},
		rpcclient.Target{Target: addr, TimeoutMillis: 1000},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	waitServerReady(t, conn)

	raw, err := net.DialTimeout("tcp4", addr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if err := raw.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(raw, http2.ClientPreface); err != nil {
		t.Fatal(err)
	}
	framer := http2.NewFramer(raw, raw)
	if err := framer.WriteSettings(); err != nil {
		t.Fatal(err)
	}
	var gotMaxStreams uint32
	var foundMaxStreams bool
	for range 4 {
		frame, err := framer.ReadFrame()
		if err != nil {
			t.Fatalf("read server SETTINGS: %v", err)
		}
		if sf, ok := frame.(*http2.SettingsFrame); ok && !sf.IsAck() {
			if val, exists := sf.Value(http2.SettingMaxConcurrentStreams); exists {
				gotMaxStreams, foundMaxStreams = val, true
			}
			break
		}
	}
	if !foundMaxStreams || gotMaxStreams != 4 {
		t.Fatalf("SETTINGS MaxConcurrentStreams = (%d, %t), want (4, true)", gotMaxStreams, foundMaxStreams)
	}

	bigCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("x-pad", strings.Repeat("a", 10<<10)))
	if err := conn.Invoke(bigCtx, workRunFullMethod, &healthpb.HealthCheckRequest{}, new(healthpb.HealthCheckResponse)); err == nil {
		t.Fatal("server accepted >8 KiB request headers")
	}
	if calls.Load() != 0 {
		t.Fatalf("handler ran %d times on >8 KiB request headers, want 0", calls.Load())
	}
}

func TestServerEndsEachSpanOnce(t *testing.T) {
	logtest.Discard(t)
	proc := newCountingSpanProcessor()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(proc))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		if err := tp.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})

	info := &grpc.UnaryServerInfo{FullMethod: workRunFullMethod}
	draining := make(chan struct{})
	serve := unaryServer(1, time.Second, draining, nil, nil)

	_, _ = serve(t.Context(), nil, info, func(context.Context, any) (any, error) { return "ok", nil })
	_, _ = serve(t.Context(), nil, info, func(context.Context, any) (any, error) { return nil, status.Error(codes.InvalidArgument, "bad") })
	_, _ = serve(t.Context(), nil, info, func(context.Context, any) (any, error) { panic("boom") })
	close(draining)
	_, _ = serve(t.Context(), nil, info, func(context.Context, any) (any, error) { return "ok", nil })

	proc.mu.Lock()
	defer proc.mu.Unlock()
	if len(proc.starts) != 4 {
		t.Fatalf("started spans = %d, want 4", len(proc.starts))
	}
	for id, starts := range proc.starts {
		if starts != 1 || proc.ends[id] != 1 {
			t.Fatalf("span %s starts=%d ends=%d, want 1/1", id, starts, proc.ends[id])
		}
	}
}
