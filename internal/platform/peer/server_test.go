package peer

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/otelconfig"
	"example.com/backend/internal/platform/runtime/oteltest"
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
	if _, err := NewServer(local.Config{}, func(*grpc.Server) {}); err == nil {
		t.Error("accepted missing configuration")
	}
	if _, err := NewServer(c, nil); err == nil {
		t.Error("accepted missing service registration")
	}
	if _, err := NewServer(c, func(*grpc.Server) {}, nil); err == nil {
		t.Error("accepted nil server option")
	}
	if _, err := NewServer(c, func(*grpc.Server) {}, WithReadiness(nil)); err == nil {
		t.Error("accepted nil readiness probe")
	}
	if _, err := NewServer(c, func(*grpc.Server) {}, WithUnaryInterceptors(nil)); err == nil {
		t.Error("accepted nil unary interceptor")
	}
}

func TestServerReturnsAndLogsOnlyPublicStatus(t *testing.T) {
	const private = "private-request"
	logs := captureLogs(t)
	serve := unaryServer(make(chan struct{}, 1), time.Second, nil, nil)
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
		{codes.OK, func(context.Context, any) (any, error) {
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
		var event struct {
			Method string `json:"method"`
			Code   string `json:"code"`
		}
		if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
			t.Fatalf("want one event: %v", err)
		}
		if strings.Contains(logs.String(), private) || event.Method != info.FullMethod || event.Code != tc.want.String() {
			t.Errorf("unexpected event: %s", logs.String())
		}
	}
}

func TestServerHoldsCapacityUntilExpiredHandlerExits(t *testing.T) {
	discardLogs(t)
	synctest.Test(t, func(t *testing.T) {
		draining := make(chan struct{})
		serve := unaryServer(make(chan struct{}, 1), time.Second, func() bool { return isClosed(draining) }, nil)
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
			if gotUncommitted := Uncommitted(stream.trailer); gotUncommitted != wantUncommitted {
				t.Errorf("%s uncommitted trailer = %t, want %t (trailer=%v)", want, gotUncommitted, wantUncommitted, stream.trailer)
			}
		}
		check(t.Context(), codes.ResourceExhausted, true)
		close(release)
		if err := <-result; status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("got %v for late reply", err)
		}
		if Uncommitted(lateStream.trailer) {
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

func TestRPCTracingPropagatesOnlyTraceparentAndDropsPeerIP(t *testing.T) {
	const (
		private     = "private-baggage-marker"
		parentTrace = "0123456789abcdef0123456789abcdef"
		secondTrace = "11111111111111111111111111111111"
		parentSpan  = "0123456789abcdef"
	)
	recorder := oteltest.RecordSpans(t)
	reader := oteltest.RecordMetrics(t)
	discardLogs(t)

	var gotDownstreamTP string
	var gotDownstreamTS []string
	var gotDownstreamBaggage []string
	downstreamAddr := peertest.StartServer(t,
		func(srv *grpc.Server) { healthpb.RegisterHealthServer(srv, &healthpb.UnimplementedHealthServer{}) },
		grpc.UnaryInterceptor(func(ctx context.Context, _ any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
			md, _ := metadata.FromIncomingContext(ctx)
			if vals := md.Get("traceparent"); len(vals) == 1 {
				gotDownstreamTP = vals[0]
			}
			gotDownstreamTS = md.Get("tracestate")
			gotDownstreamBaggage = md.Get("baggage")
			return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
		}),
	)
	downstreamConn, err := rpcclient.ConnectLocal("catalog",
		rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1500, MaxBytes: 4096},
		rpcclient.Target{Target: downstreamAddr, TimeoutMillis: 500},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer downstreamConn.Close()

	var serverBaggage string
	var serverTraceStateLen int
	var serverAuth []string
	lis := listenLocal(t)
	addr := lis.Addr().String()
	srv, err := NewServer(local.Config{
		Profile: "local", ListenOn: addr,
		TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 4,
	}, func(g *grpc.Server) {
		g.RegisterService(&workServiceDesc, unaryHandler[healthpb.HealthCheckRequest, healthpb.HealthCheckResponse](func(ctx context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
			if req.GetService() == "fail" {
				return nil, status.Error(codes.Unavailable, private)
			}
			serverBaggage = baggage.FromContext(ctx).String()
			serverTraceStateLen = trace.SpanContextFromContext(ctx).TraceState().Len()
			md, _ := metadata.FromIncomingContext(ctx)
			serverAuth = md.Get("authorization")
			return healthpb.NewHealthClient(downstreamConn).Check(ctx, &healthpb.HealthCheckRequest{})
		}))
	})
	if err != nil {
		_ = lis.Close()
		t.Fatal(err)
	}
	startPeerServer(t, srv, lis)

	rawConn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer rawConn.Close()

	callCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs(
		"traceparent", "00-"+parentTrace+"-"+parentSpan+"-01",
		"traceparent", "00-"+secondTrace+"-00f067aa0ba902b8-01",
		"tracestate", "vendor="+private,
		"baggage", "k="+private,
		"authorization", "Bearer "+private,
	))
	if err := rawConn.Invoke(callCtx, workRunFullMethod, &healthpb.HealthCheckRequest{}, new(healthpb.HealthCheckResponse), grpc.WaitForReady(true)); err != nil {
		t.Fatal(err)
	}
	if serverBaggage != "" || serverTraceStateLen != 0 {
		t.Fatalf("server extracted private trace metadata: baggage=%q tracestateLen=%d", serverBaggage, serverTraceStateLen)
	}
	if len(serverAuth) != 1 || serverAuth[0] != "Bearer "+private {
		t.Fatalf("server lost incoming authorization metadata: %v", serverAuth)
	}
	if !strings.Contains(gotDownstreamTP, parentTrace) || len(gotDownstreamTS) != 0 || len(gotDownstreamBaggage) != 0 {
		t.Fatalf("downstream received unsafe trace metadata: tp=%q ts=%v baggage=%v", gotDownstreamTP, gotDownstreamTS, gotDownstreamBaggage)
	}

	if err := rawConn.Invoke(t.Context(), workRunFullMethod, &healthpb.HealthCheckRequest{Service: "fail"}, new(healthpb.HealthCheckResponse)); status.Code(err) != codes.Unavailable || strings.Contains(err.Error(), private) {
		t.Fatalf("error call = %v, want sanitized Unavailable", err)
	}
	_ = rawConn.Close()
	srv.Stop()

	spans := recorder.Ended()
	if len(spans) != 3 {
		t.Fatalf("got %d spans, want 3 (ok server + client + fail server)", len(spans))
	}
	sawParentServer, sawParentClient, sawFailServer := false, false, false
	for _, span := range spans {
		for _, kv := range span.Attributes() {
			k, v := string(kv.Key), kv.Value.String()
			if strings.HasPrefix(k, "net.peer.") || strings.HasPrefix(k, "network.peer.") ||
				k == "server.address" || k == "server.port" ||
				strings.Contains(v, "127.0.0.1") || strings.Contains(v, private) {
				t.Errorf("unsafe span attribute %s=%s on %s", k, v, span.Name())
			}
		}
		if strings.Contains(span.Status().Description, private) {
			t.Errorf("private error leaked in span status: %+v", span.Status())
		}
		switch {
		case span.SpanKind() == trace.SpanKindServer && span.SpanContext().TraceID().String() == parentTrace:
			sawParentServer = true
		case span.SpanKind() == trace.SpanKindClient && span.SpanContext().TraceID().String() == parentTrace:
			sawParentClient = true
		case span.SpanKind() == trace.SpanKindServer && span.Status().Code == otelcodes.Error:
			sawFailServer = true
			if span.Status().Description != codes.Unavailable.String() {
				t.Errorf("fail server span status = %+v, want Error/Unavailable", span.Status())
			}
		}
	}
	if !sawParentServer || !sawParentClient || !sawFailServer {
		t.Fatalf("missing expected spans: parentServer=%t parentClient=%t failServer=%t", sawParentServer, sawParentClient, sawFailServer)
	}

	rm := oteltest.CollectMetrics(t, reader)
	serverPoints := oteltest.HistogramPoints(t, rm, "rpc.server.call.duration")
	if len(serverPoints) == 0 {
		t.Fatal("missing rpc.server.call.duration histogram")
	}
	var serverCount uint64
	for _, dp := range serverPoints {
		serverCount += dp.Count
		for _, kv := range dp.Attributes.ToSlice() {
			k := string(kv.Key)
			if k == "server.address" || k == "server.port" || strings.HasPrefix(k, "network.peer.") {
				t.Errorf("high-cardinality attribute %s leaked into rpc.server.call.duration", k)
			}
		}
	}
	if serverCount != 2 {
		t.Fatalf("rpc.server.call.duration total count = %d, want 2", serverCount)
	}
	clientPoints := oteltest.HistogramPoints(t, rm, "rpc.client.call.duration")
	if len(clientPoints) == 0 {
		t.Fatal("missing rpc.client.call.duration histogram")
	}
	var sawCatalogPeer bool
	for _, dp := range clientPoints {
		if v, ok := dp.Attributes.Value(attribute.Key("rpc.peer")); ok && v.AsString() == "catalog" {
			sawCatalogPeer = true
		}
		for _, kv := range dp.Attributes.ToSlice() {
			k := string(kv.Key)
			if k == "server.address" || k == "server.port" || strings.HasPrefix(k, "network.peer.") {
				t.Errorf("high-cardinality attribute %s leaked into rpc.client.call.duration", k)
			}
		}
	}
	if !sawCatalogPeer {
		t.Fatal("rpc.client.call.duration missing rpc.peer=catalog attribute")
	}
}

func TestServerOtelProvidersAndMeterIsolation(t *testing.T) {
	discardLogs(t)

	t.Run("explicit_providers", func(t *testing.T) {
		sr := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()), sdktrace.WithSpanProcessor(sr))
		t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

		mr := sdkmetric.NewManualReader()
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(mr), sdkmetric.WithView(otelconfig.MetricViews()...))
		t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

		lis := listenLocal(t)
		srv, err := NewServer(local.Config{
			Profile: "local", ListenOn: lis.Addr().String(),
			TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 2,
		}, func(*grpc.Server) {}, WithMeterProvider(mp), WithTracerProvider(tp))
		if err != nil {
			_ = lis.Close()
			t.Fatal(err)
		}
		startPeerServer(t, srv, lis)

		rawConn, err := grpc.NewClient("passthrough:///"+lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		defer rawConn.Close()
		if _, err := healthpb.NewHealthClient(rawConn).Check(t.Context(), &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true)); err != nil {
			t.Fatal(err)
		}
		_ = rawConn.Close()
		srv.Stop()
		if len(sr.Ended()) != 1 {
			t.Fatalf("explicit tracer recorded %d spans, want 1", len(sr.Ended()))
		}
		var total uint64
		for _, dp := range oteltest.HistogramPoints(t, oteltest.CollectMetrics(t, mr), "rpc.server.call.duration") {
			total += dp.Count
		}
		if total != 1 {
			t.Fatalf("explicit meter recorded %d calls, want 1", total)
		}
	})

	for _, name := range []string{"first_isolated_run", "second_isolated_run"} {
		t.Run(name, func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)
			lis := listenLocal(t)
			srv, err := NewServer(local.Config{
				Profile: "local", ListenOn: lis.Addr().String(),
				TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 2,
			}, func(*grpc.Server) {})
			if err != nil {
				_ = lis.Close()
				t.Fatal(err)
			}
			startPeerServer(t, srv, lis)

			rawConn, err := grpc.NewClient("passthrough:///"+lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer rawConn.Close()
			if _, err := healthpb.NewHealthClient(rawConn).Check(t.Context(), &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true)); err != nil {
				t.Fatal(err)
			}
			_ = rawConn.Close()
			srv.Stop()
			var total uint64
			for _, dp := range oteltest.HistogramPoints(t, oteltest.CollectMetrics(t, reader), "rpc.server.call.duration") {
				total += dp.Count
			}
			if total != 1 {
				t.Fatalf("%s recorded %d calls, want 1", name, total)
			}
		})
	}
}

type unaryService[Req, Resp any] interface {
	Call(context.Context, *Req) (*Resp, error)
}

type unaryHandler[Req, Resp any] func(context.Context, *Req) (*Resp, error)

func (fn unaryHandler[Req, Resp]) Call(ctx context.Context, req *Req) (*Resp, error) {
	return fn(ctx, req)
}

func unaryServiceDesc[Req, Resp any](serviceName, methodName string) grpc.ServiceDesc {
	fullMethod := "/" + serviceName + "/" + methodName
	return grpc.ServiceDesc{
		ServiceName: serviceName,
		HandlerType: (*unaryService[Req, Resp])(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: methodName,
				Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
					in := new(Req)
					if err := dec(in); err != nil {
						return nil, err
					}
					svc, ok := srv.(unaryService[Req, Resp])
					if !ok {
						return nil, status.Error(codes.Internal, "invalid handler")
					}
					if interceptor == nil {
						return svc.Call(ctx, in)
					}
					info := &grpc.UnaryServerInfo{Server: srv, FullMethod: fullMethod}
					return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
						msg, ok := req.(*Req)
						if !ok {
							return nil, status.Error(codes.Internal, "invalid request")
						}
						return svc.Call(ctx, msg)
					})
				},
			},
		},
	}
}

const (
	workRunFullMethod = "/test.v1.Work/Run"
	echoFullMethod    = "/test.v1.Echo/Echo"
)

var (
	workServiceDesc = unaryServiceDesc[healthpb.HealthCheckRequest, healthpb.HealthCheckResponse]("test.v1.Work", "Run")
	echoServiceDesc = unaryServiceDesc[healthpb.HealthCheckRequest, healthpb.HealthCheckRequest]("test.v1.Echo", "Echo")
)

func listenLocal(t *testing.T) net.Listener {
	t.Helper()
	lis, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return lis
}

func startPeerServer(t *testing.T, srv *Server, lis net.Listener) {
	t.Helper()
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.serveWithListener(t.Context(), lis) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-serveDone; err != nil {
			t.Error(err)
		}
	})
}

func freeTestAddr(t *testing.T) string {
	t.Helper()
	l := listenLocal(t)
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func waitServerReady(t *testing.T, conn *grpc.ClientConn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	client := healthpb.NewHealthClient(conn)
	for {
		resp, err := client.Check(ctx, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true))
		if err == nil && resp.GetStatus() == healthpb.HealthCheckResponse_SERVING {
			return
		}
		if status.Code(err) != codes.DeadlineExceeded || ctx.Err() != nil || time.Until(deadline) <= rpcclient.CallerReserve {
			t.Fatalf("peer server did not become ready: resp=%v err=%v", resp, err)
		}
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

func startLocalWorkServer(t *testing.T, name string, maxConcurrent int, fn unaryHandler[healthpb.HealthCheckRequest, healthpb.HealthCheckResponse]) (*grpc.ClientConn, string) {
	t.Helper()
	lis := listenLocal(t)
	addr := lis.Addr().String()
	srv, err := NewServer(local.Config{
		Profile: "local", ListenOn: addr,
		TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: maxConcurrent,
	}, func(g *grpc.Server) {
		g.RegisterService(&workServiceDesc, fn)
	})
	if err != nil {
		_ = lis.Close()
		t.Fatal(err)
	}
	startPeerServer(t, srv, lis)
	conn, err := rpcclient.ConnectLocal(name,
		rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 4096},
		rpcclient.Target{Target: addr, TimeoutMillis: 1500},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	waitServerReady(t, conn)
	return conn, addr
}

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
	discardLogs(t)

	var nilServer *Server
	nilServer.Stop()
	if err := nilServer.Serve(t.Context()); err == nil {
		t.Fatal("nil server accepted Serve")
	}
	nilLis := &failingListener{addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}}
	if err := nilServer.serveWithListener(t.Context(), nilLis); err == nil || !nilLis.closed.Load() {
		t.Fatalf("nil server serveWithListener = %v closed=%t, want error and closed listener", err, nilLis.closed.Load())
	}
	var zeroServer Server
	zeroServer.Stop()
	if err := zeroServer.Serve(t.Context()); err == nil {
		t.Fatal("zero server accepted Serve")
	}
	zeroLis := &failingListener{addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}}
	if err := zeroServer.serveWithListener(t.Context(), zeroLis); err == nil || !zeroLis.closed.Load() {
		t.Fatalf("zero server serveWithListener = %v closed=%t, want error and closed listener", err, zeroLis.closed.Load())
	}

	t.Run("nilStartupClosesListener", func(t *testing.T) {
		s, err := NewServer(local.Config{
			Profile: "local", ListenOn: "127.0.0.1:8081",
			TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
		}, func(*grpc.Server) {})
		if err != nil {
			t.Fatal(err)
		}
		fl := &failingListener{addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}}
		if err := s.serveWithListener(nil, fl); err == nil || !fl.closed.Load() { //nolint:staticcheck // SA1012: intentionally exercises nil startup context guard
			t.Fatalf("serveWithListener(nil) = %v closed=%t, want error and closed listener", err, fl.closed.Load())
		}
	})

	t.Run("drainBeforeServeBoundShutsDownHealthServer", func(t *testing.T) {
		lis := listenLocal(t)
		var s *Server
		var err error
		s, err = NewServer(local.Config{
			Profile: "local", ListenOn: lis.Addr().String(),
			TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
		}, func(*grpc.Server) {
			s.beginDrain()
		})
		if err != nil {
			_ = lis.Close()
			t.Fatal(err)
		}
		startPeerServer(t, s, lis)
		deadline := time.Now().Add(2 * time.Second)
		for {
			s.mu.Lock()
			hs := s.healthServer
			s.mu.Unlock()
			if hs != nil {
				resp, checkErr := hs.Check(t.Context(), &healthpb.HealthCheckRequest{})
				if checkErr != nil || resp.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
					t.Fatalf("healthServer after pre-bound beginDrain = (%v, %v), want NOT_SERVING", resp, checkErr)
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("healthServer was never published")
			}
			time.Sleep(time.Millisecond)
		}
	})

	t.Run("occupiedPort", func(t *testing.T) {
		occupied := listenLocal(t)
		defer occupied.Close()
		s, err := NewServer(local.Config{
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
		s, err := NewServer(local.Config{
			Profile: "local", ListenOn: "127.0.0.1:8081",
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
		s1, err := NewServer(local.Config{
			Profile: "local", ListenOn: "127.0.0.1:8081",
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
		s2, err := NewServer(local.Config{
			Profile: "local", ListenOn: "127.0.0.1:8081",
			TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
		}, func(*grpc.Server) {})
		if err != nil {
			t.Fatal(err)
		}
		if err := s2.Serve(expiredCtx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Serve with expired startup = %v, want context.DeadlineExceeded", err)
		}

		midCtx, cancelMid := context.WithCancel(t.Context())
		lis := listenLocal(t)
		s3, err := NewServer(local.Config{
			Profile: "local", ListenOn: lis.Addr().String(),
			TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
		}, func(*grpc.Server) {
			cancelMid()
		})
		if err != nil {
			_ = lis.Close()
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
		pre, err := NewServer(local.Config{
			Profile: "local", ListenOn: "127.0.0.1:8081",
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
		srv, err := NewServer(local.Config{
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

func TestForcedDrainReturnsBeforeBlockedHandler(t *testing.T) {
	t.Run("business_operation", func(t *testing.T) { testBlockedDrain(t, false) })
	t.Run("completion_log", func(t *testing.T) { testBlockedDrain(t, true) })
}

func testBlockedDrain(t *testing.T, blockLog bool) {
	discardLogs(t)
	lis := listenLocal(t)
	addr := lis.Addr().String()
	entered, release, exited := make(chan struct{}), make(chan struct{}), make(chan struct{})
	block := sync.OnceFunc(func() {
		close(entered)
		<-release
		close(exited)
	})
	srv, err := NewServer(local.Config{
		Profile: "local", ListenOn: addr, TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 1,
	}, func(g *grpc.Server) {
		g.RegisterService(&workServiceDesc, unaryHandler[healthpb.HealthCheckRequest, healthpb.HealthCheckResponse](func(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
			if blockLog {
				slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{
					ReplaceAttr: func(_ []string, attr slog.Attr) slog.Attr {
						if attr.Key == slog.MessageKey {
							block()
						}
						return attr
					},
				})))
			} else {
				block()
			}
			return &healthpb.HealthCheckResponse{}, nil
		}))
	})
	if err != nil {
		_ = lis.Close()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.serveWithListener(t.Context(), lis) }()
	defer srv.Stop()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	call := make(chan error, 1)
	go func() {
		call <- conn.Invoke(t.Context(), workRunFullMethod, &healthpb.HealthCheckRequest{}, new(healthpb.HealthCheckResponse), grpc.WaitForReady(true))
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("RPC never entered")
	}
	go srv.Stop()
	select {
	case err := <-done:
		if !errors.Is(err, ErrServe) || !errors.Is(err, ErrDrainTimeout) {
			t.Fatalf("forced shutdown returned %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown still waiting for handler after force stop")
	}
	if err := <-call; err == nil {
		t.Fatal("interrupted RPC succeeded")
	}
	unblock()
	<-exited
}

func TestServerDrainPreservesInFlightAndRefusesNew(t *testing.T) {
	discardLogs(t)
	lis := listenLocal(t)
	addr := lis.Addr().String()
	entered := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var probeCalls atomic.Int32

	srv, err := NewServer(local.Config{
		Profile: "local", ListenOn: addr,
		TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 2,
	}, func(g *grpc.Server) {
		g.RegisterService(&workServiceDesc, unaryHandler[healthpb.HealthCheckRequest, healthpb.HealthCheckResponse](func(_ context.Context, _ *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
			close(entered)
			<-release
			return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
		}))
	}, WithReadiness(func(context.Context) bool {
		probeCalls.Add(1)
		return true
	}))
	if err != nil {
		_ = lis.Close()
		t.Fatal(err)
	}
	startPeerServer(t, srv, lis)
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
	if !Uncommitted(trailer) {
		t.Fatalf("drain refusal trailer = %v, want write-outcome=uncommitted", trailer)
	}
	var healthTrailer metadata.MD
	if _, err := healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{}, grpc.Trailer(&healthTrailer)); status.Code(err) != codes.Unavailable {
		t.Fatalf("Health/Check during drain = %v, want Unavailable", err)
	}
	if !Uncommitted(healthTrailer) {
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
	discardLogs(t)
	lis := listenLocal(t)
	addr := lis.Addr().String()
	srv, err := NewServer(local.Config{
		Profile: "local", ListenOn: addr,
		TimeoutMillis: 250, MaxBytes: 4096, MaxConcurrent: 2,
	}, func(*grpc.Server) {})
	if err != nil {
		_ = lis.Close()
		t.Fatal(err)
	}
	startPeerServer(t, srv, lis)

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
	discardLogs(t)
	dir := peertest.WriteStandardPKI(t, time.Now(), "quotes.test")
	lis := listenLocal(t)
	addr := lis.Addr().String()

	var readyA, readyB atomic.Bool
	readyA.Store(true)
	readyB.Store(true)
	var callsA, callsB atomic.Int32

	serviceOnly, err := ServiceOnlyInterceptor([]string{"quotes.test"}, []string{
		healthpb.Health_Check_FullMethodName,
		workRunFullMethod,
	})
	if err != nil {
		_ = lis.Close()
		t.Fatal(err)
	}
	var drainDuringProbe atomic.Bool
	var srv *Server
	srv, err = NewTLSServer(local.Server{
		ListenOn: addr, TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 4000,
	}, peertest.TLSFiles(dir, "server"), []string{"quotes.test"}, func(g *grpc.Server) {
		g.RegisterService(&workServiceDesc, unaryHandler[healthpb.HealthCheckRequest, healthpb.HealthCheckResponse](func(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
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
		_ = lis.Close()
		t.Fatal(err)
	}
	startPeerServer(t, srv, lis)

	conn, err := rpcclient.ConnectTLS("contracts",
		rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 2500, MaxBytes: 4096},
		rpcclient.Target{Target: addr, TimeoutMillis: 1000},
		peertest.TLSFiles(dir, "quotes.test"),
		"server.test",
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	waitServerReady(t, conn)

	hc := healthpb.NewHealthClient(conn)

	t.Run("readinessShortCircuitAndRecovery", func(t *testing.T) {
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
	})

	t.Run("authAndMethodAllowlist", func(t *testing.T) {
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
	})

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

	t.Run("unprotectedListDisabled", func(t *testing.T) {
		localLis := listenLocal(t)
		localAddr := localLis.Addr().String()
		localSrv, err := NewServer(local.Config{
			Profile: "local", ListenOn: localAddr,
			TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
		}, func(*grpc.Server) {}, WithReadiness(func(context.Context) bool { return false }))
		if err != nil {
			_ = localLis.Close()
			t.Fatal(err)
		}
		startPeerServer(t, localSrv, localLis)
		localConn, err := rpcclient.ConnectLocal("localhealth",
			rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1500, MaxBytes: 4096},
			rpcclient.Target{Target: localAddr, TimeoutMillis: 1000},
		)
		if err != nil {
			t.Fatal(err)
		}
		defer localConn.Close()
		localHC := healthpb.NewHealthClient(localConn)
		resp, err := localHC.Check(t.Context(), &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true))
		if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
			t.Fatalf("degraded local Health/Check = (%v, %v), want NOT_SERVING", resp, err)
		}
		if _, err := localHC.List(t.Context(), &healthpb.HealthListRequest{}); status.Code(err) != codes.Unimplemented {
			t.Fatalf("unprotected Health/List = %v, want Unimplemented", err)
		}
	})

	t.Run("directCheckContextErrors", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			base := health.NewServer()
			base.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
			rhs := &readinessHealthServer{
				base: base,
				ready: []func(context.Context) bool{
					func(ctx context.Context) bool {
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
				base.Shutdown()
				return true
			}
			resp, err := rhs.Check(t.Context(), &healthpb.HealthCheckRequest{})
			if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
				t.Fatalf("drain during last probe = (%v, %v), want NOT_SERVING", resp, err)
			}
		})
	})
}

func TestServerMaxConcurrentStreamsAndOverload(t *testing.T) {
	discardLogs(t)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var calls atomic.Int32
	conn, _ := startLocalWorkServer(t, "overload", 1, func(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
		return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
	})
	firstDone := make(chan error, 1)
	var firstWG sync.WaitGroup
	t.Cleanup(func() {
		unblock()
		firstWG.Wait()
	})
	firstWG.Go(func() {
		firstDone <- conn.Invoke(t.Context(), workRunFullMethod, &healthpb.HealthCheckRequest{}, new(healthpb.HealthCheckResponse))
	})
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first RPC did not enter handler")
	}
	var trailer metadata.MD
	if err := conn.Invoke(t.Context(), workRunFullMethod, &healthpb.HealthCheckRequest{}, new(healthpb.HealthCheckResponse), grpc.Trailer(&trailer)); status.Code(err) != codes.ResourceExhausted || !Uncommitted(trailer) {
		t.Fatalf("second concurrent RPC = (%v, %v), want ResourceExhausted + uncommitted", err, trailer)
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
	discardLogs(t)
	var calls atomic.Int32
	conn, addr := startLocalWorkServer(t, "limits", 3, func(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
		calls.Add(1)
		return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
	})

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

func TestServerEnforcesMaxRecvAndSendMsgSizeWithBareClient(t *testing.T) {
	discardLogs(t)
	const maxBytes = 512
	exactPayload := strings.Repeat("a", maxBytes-3)
	overPayload := strings.Repeat("b", maxBytes-2)
	if got := proto.Size(&healthpb.HealthCheckRequest{Service: exactPayload}); got != maxBytes {
		t.Fatalf("exact payload size = %d, want %d", got, maxBytes)
	}
	if got := proto.Size(&healthpb.HealthCheckRequest{Service: overPayload}); got != maxBytes+1 {
		t.Fatalf("over payload size = %d, want %d", got, maxBytes+1)
	}

	lis := listenLocal(t)
	addr := lis.Addr().String()
	var handlerCalls atomic.Int32
	srv, err := NewServer(local.Config{
		Profile:       "local",
		ListenOn:      addr,
		TimeoutMillis: 1000,
		MaxBytes:      maxBytes,
		MaxConcurrent: 4,
	}, func(g *grpc.Server) {
		g.RegisterService(&echoServiceDesc, unaryHandler[healthpb.HealthCheckRequest, healthpb.HealthCheckRequest](func(_ context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckRequest, error) {
			handlerCalls.Add(1)
			switch req.GetService() {
			case "send-exact":
				return &healthpb.HealthCheckRequest{Service: exactPayload}, nil
			case "send-over":
				return &healthpb.HealthCheckRequest{Service: overPayload}, nil
			default:
				return &healthpb.HealthCheckRequest{Service: "ok"}, nil
			}
		}))
	})
	if err != nil {
		_ = lis.Close()
		t.Fatal(err)
	}
	startPeerServer(t, srv, lis)

	bareConn, err := grpc.NewClient(
		"passthrough:///"+addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallSendMsgSize(1<<20),
			grpc.MaxCallRecvMsgSize(1<<20),
		),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer bareConn.Close()

	readyCtx, cancelReady := context.WithTimeout(t.Context(), 3*time.Second)
	resp, err := healthpb.NewHealthClient(bareConn).Check(readyCtx, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true))
	cancelReady()
	if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("server did not become ready: resp=%v err=%v", resp, err)
	}

	reply := new(healthpb.HealthCheckRequest)
	if err := bareConn.Invoke(t.Context(), echoFullMethod, &healthpb.HealthCheckRequest{Service: exactPayload}, reply); err != nil || reply.GetService() != "ok" {
		t.Fatalf("MaxBytes recv = (%v, %v), want ok", reply, err)
	}

	beforeOverRecv := handlerCalls.Load()
	if err := bareConn.Invoke(t.Context(), echoFullMethod, &healthpb.HealthCheckRequest{Service: overPayload}, new(healthpb.HealthCheckRequest)); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("MaxBytes+1 recv = %v, want ResourceExhausted", err)
	}
	if handlerCalls.Load() != beforeOverRecv {
		t.Fatalf("handler ran on MaxBytes+1 recv: before=%d after=%d", beforeOverRecv, handlerCalls.Load())
	}

	exactReply := new(healthpb.HealthCheckRequest)
	if err := bareConn.Invoke(t.Context(), echoFullMethod, &healthpb.HealthCheckRequest{Service: "send-exact"}, exactReply); err != nil || exactReply.GetService() != exactPayload {
		t.Fatalf("MaxBytes send = (%dB, %v), want %dB payload", len(exactReply.GetService()), err, len(exactPayload))
	}

	if err := bareConn.Invoke(t.Context(), echoFullMethod, &healthpb.HealthCheckRequest{Service: "send-over"}, new(healthpb.HealthCheckRequest)); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("MaxBytes+1 send = %v, want ResourceExhausted", err)
	}
}

func TestServerServeContextDrainAndIndependentInstances(t *testing.T) {
	discardLogs(t)

	lisA := listenLocal(t)
	addrA := lisA.Addr().String()
	lisB := listenLocal(t)
	addrB := lisB.Addr().String()

	entered := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)

	srvA, err := NewServer(local.Config{
		Profile: "local", ListenOn: addrA,
		TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 4,
	}, func(g *grpc.Server) {
		g.RegisterService(&workServiceDesc, unaryHandler[healthpb.HealthCheckRequest, healthpb.HealthCheckResponse](func(_ context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
			if req.GetService() == "hold" {
				close(entered)
				<-release
			}
			return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
		}))
	})
	if err != nil {
		_ = lisA.Close()
		_ = lisB.Close()
		t.Fatal(err)
	}
	srvA.wrapUp = 200 * time.Millisecond

	srvB, err := NewServer(local.Config{
		Profile: "local", ListenOn: addrB,
		TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 4,
	}, func(g *grpc.Server) {
		g.RegisterService(&workServiceDesc, unaryHandler[healthpb.HealthCheckRequest, healthpb.HealthCheckResponse](func(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
			return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
		}))
	})
	if err != nil {
		_ = lisA.Close()
		_ = lisB.Close()
		t.Fatal(err)
	}
	srvB.wrapUp = 0

	ctxA, cancelA := context.WithCancel(t.Context())
	defer cancelA()
	ctxB, cancelB := context.WithCancel(t.Context())
	defer cancelB()

	doneA := make(chan error, 1)
	doneB := make(chan error, 1)
	go func() { doneA <- srvA.serveWithListener(ctxA, lisA) }()
	go func() { doneB <- srvB.serveWithListener(ctxB, lisB) }()

	connA, err := rpcclient.ConnectLocal("peer-a",
		rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 4096},
		rpcclient.Target{Target: addrA, TimeoutMillis: 1500},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer connA.Close()

	connB, err := rpcclient.ConnectLocal("peer-b",
		rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 4096},
		rpcclient.Target{Target: addrB, TimeoutMillis: 1500},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer connB.Close()

	waitServerReady(t, connA)
	waitServerReady(t, connB)

	inFlight := make(chan error, 1)
	go func() {
		inFlight <- connA.Invoke(t.Context(), workRunFullMethod, &healthpb.HealthCheckRequest{Service: "hold"}, new(healthpb.HealthCheckResponse))
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight RPC did not reach srvA")
	}

	cancelA()

	var trailer metadata.MD
	err = connA.Invoke(t.Context(), workRunFullMethod, &healthpb.HealthCheckRequest{}, new(healthpb.HealthCheckResponse), grpc.Trailer(&trailer))
	if status.Code(err) != codes.Unavailable || !Uncommitted(trailer) {
		t.Fatalf("new RPC to draining srvA = (%v, %v), want Unavailable + uncommitted", err, trailer)
	}
	var healthTrailer metadata.MD
	if _, err := healthpb.NewHealthClient(connA).Check(t.Context(), &healthpb.HealthCheckRequest{}, grpc.Trailer(&healthTrailer)); status.Code(err) != codes.Unavailable || !Uncommitted(healthTrailer) {
		t.Fatalf("Health/Check to draining srvA = (%v, %v), want Unavailable + uncommitted", err, healthTrailer)
	}

	if !rpcclient.Ready(t.Context(), connB) {
		t.Fatal("independent srvB reported not ready while srvA was draining")
	}
	if err := connB.Invoke(t.Context(), workRunFullMethod, &healthpb.HealthCheckRequest{}, new(healthpb.HealthCheckResponse)); err != nil {
		t.Fatalf("independent srvB RPC while srvA draining = %v, want nil", err)
	}

	unblock()
	select {
	case err := <-inFlight:
		if err != nil {
			t.Fatalf("in-flight RPC on srvA = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight RPC on srvA did not finish")
	}

	select {
	case err := <-doneA:
		if err != nil {
			t.Fatalf("srvA.Serve(ctxA) = %v, want nil", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("srvA did not exit after cancelA")
	}

	if err := connB.Invoke(t.Context(), workRunFullMethod, &healthpb.HealthCheckRequest{}, new(healthpb.HealthCheckResponse)); err != nil {
		t.Fatalf("independent srvB RPC after srvA exited = %v, want nil", err)
	}

	cancelB()
	select {
	case err := <-doneB:
		if err != nil {
			t.Fatalf("srvB.Serve(ctxB) = %v, want nil", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("srvB did not exit after cancelB")
	}
}

func TestServerConcurrentCancelAndStop(t *testing.T) {
	discardLogs(t)
	lis := listenLocal(t)
	addr := lis.Addr().String()
	srv, err := NewServer(local.Config{
		Profile: "local", ListenOn: addr,
		TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
	}, func(*grpc.Server) {})
	if err != nil {
		_ = lis.Close()
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- srv.serveWithListener(ctx, lis) }()

	conn, err := rpcclient.ConnectLocal("race-stop",
		rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1500, MaxBytes: 4096},
		rpcclient.Target{Target: addr, TimeoutMillis: 500},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	waitServerReady(t, conn)

	start := time.Now()
	var wg sync.WaitGroup
	wg.Go(cancel)
	for range 4 {
		wg.Go(srv.Stop)
	}
	wg.Wait()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve after concurrent cancel+Stop = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not exit after concurrent cancel+Stop")
	}
	if elapsed := time.Since(start); elapsed > 700*time.Millisecond {
		t.Fatalf("explicit Stop waited for wrapUp (%v)", elapsed)
	}
}

func TestServeLogsProcessRuntimeOnlyAfterStart(t *testing.T) {
	logs := captureLogs(t)

	canceled, cancelCanceled := context.WithCancel(t.Context())
	cancelCanceled()
	failedLis, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	failedSrv, err := NewServer(local.Config{
		Profile: "local", ListenOn: failedLis.Addr().String(),
		TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
	}, func(*grpc.Server) {})
	if err != nil {
		_ = failedLis.Close()
		t.Fatal(err)
	}
	if err := failedSrv.serveWithListener(canceled, failedLis); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled serve = %v, want context.Canceled", err)
	}
	if strings.Contains(logs.String(), `"process_runtime"`) {
		t.Fatalf("canceled startup emitted process_runtime log: %s", logs.String())
	}

	lis, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	srv, err := NewServer(local.Config{
		Profile: "local", ListenOn: addr,
		TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2,
	}, func(*grpc.Server) {})
	if err != nil {
		_ = lis.Close()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.serveWithListener(t.Context(), lis) }()

	conn, err := rpcclient.ConnectLocal("runtime-log",
		rpcclient.Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1500, MaxBytes: 4096},
		rpcclient.Target{Target: addr, TimeoutMillis: 500},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	waitServerReady(t, conn)
	srv.Stop()
	if err := <-done; err != nil {
		t.Fatalf("Serve() = %v", err)
	}
	out := logs.String()
	if !strings.Contains(out, `"msg":"process_runtime"`) || !strings.Contains(out, `"role":"rpc"`) {
		t.Fatalf("missing process_runtime rpc log: %s", out)
	}
}
