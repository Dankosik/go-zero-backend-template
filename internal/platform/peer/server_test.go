package peer

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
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
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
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
}

func TestServerReturnsAndLogsOnlyPublicStatus(t *testing.T) {
	const private = "private-request"
	logs := logtest.NewCollector(t)
	serve := unaryServer(1, time.Second, nil, nil)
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
			ObserveAccess(ctx, "service", "allowed")
			ObserveAccess(ctx, private, private)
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
		serve := unaryServer(1, time.Second, draining, nil)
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
	serve := unaryServer(1, time.Second, nil, []string{"portal.test"})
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

	serve := unaryServer(1, time.Second, nil, nil)
	info := &grpc.UnaryServerInfo{FullMethod: "/rates.v1.RatesService/GetRate"}
	var gotBaggage string
	if _, err := serve(incoming, nil, info, func(ctx context.Context, _ any) (any, error) {
		gotBaggage = baggage.FromContext(ctx).String()
		ObserveAccess(ctx, "service", "allowed")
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
	serve := unaryServer(1, time.Second, nil, nil)
	info := &grpc.UnaryServerInfo{FullMethod: "/invitations.v1.InvitationsService/CreateInvitation"}
	const opRef = "0123456789abcdef"

	if _, err := serve(t.Context(), nil, info, func(ctx context.Context, _ any) (any, error) {
		ObserveAccess(ctx, "delegated", "allowed")
		ObserveOperation(ctx, opRef, "")
		ObserveOperation(ctx, "", "replayed")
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
		ObserveOperation(ctx, opRef, "created")
		ObserveOperation(ctx, "invalid-secret-key", "invalid-outcome")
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
		srv := grpc.NewServer(grpc.UnaryInterceptor(unaryServer(1, time.Second, nil, nil)))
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
