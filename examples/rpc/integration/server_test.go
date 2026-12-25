package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	rpc "example.com/backend/examples/rpc/access"
	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/internal/platform/delegation"
	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	local "example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/mtls"
	identitytest "example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/probe"
)

const marker = "private-invitation-probe"

type outcome struct {
	code   codes.Code
	reason string
}

type scenario struct {
	name                 string
	profile              rpc.Profile
	check, claim, lookup outcome
	calls                int32
}

type rates struct {
	ratesv1.UnimplementedRatesServiceServer
	calls          atomic.Int32
	expectDelegate bool
}

func unverifiedClaims() []metadata.MD {
	return []metadata.MD{
		metadata.Pairs("authorization", "Bearer "+marker),
		metadata.Pairs("x-delegator", "wrong.test", "x-user-id", marker),
		metadata.Pairs("cookie", marker, "idempotency-key", marker),
	}
}

func (s *rates) GetRate(ctx context.Context, req *ratesv1.GetRateRequest) (*ratesv1.GetRateResponse, error) {
	if s.expectDelegate {
		d, ok := delegation.Caller(ctx)
		if !ok || d.Peer != "gateway.test" || d.Delegator != "gateway.test" || d.ClientID != "gateway-api" || d.Access.Subject != "admin" {
			return nil, status.Error(codes.Internal, "missing verified delegation")
		}
	}
	s.calls.Add(1)
	return &ratesv1.GetRateResponse{Tier: req.Tier, RateBps: new(int64(250))}, nil
}

func files(dir, name string) peer.TLS {
	return peer.TLS{
		CAFile:   filepath.Join(dir, "ca.pem"),
		CertFile: filepath.Join(dir, name+".pem"),
		KeyFile:  filepath.Join(dir, name+".key"),
	}
}

func address(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func connect(t *testing.T, addr, dir, client string) *grpc.ClientConn {
	t.Helper()
	c := rpcclient.Caller{ListenOn: "127.0.0.2:8080", MaxBytes: 4096, TimeoutMillis: 4000}
	conn, err := rpcclient.ConnectTLS("rates", c, rpcclient.Target{Target: addr, TimeoutMillis: 3000}, files(dir, client), "server.test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func startRates(t *testing.T, dir string, profile rpc.Profile, logs io.Writer) (string, *rates, func()) {
	t.Helper()
	addr := address(t)
	cfg := local.Server{ListenOn: addr, MaxConcurrent: 2, MaxBytes: 4096, TimeoutMillis: 1000, ShutdownWaitMillis: 4000}
	svc := &rates{expectDelegate: profile.GetRate == rpc.RequiresUser}
	server, err := rpc.NewServer(cfg, files(dir, "server"), profile, svc)
	if err != nil {
		t.Fatal(err)
	}
	if logs != nil {
		prev := slog.Default()
		slog.SetDefault(local.NewLogger(logs))
		t.Cleanup(func() { slog.SetDefault(prev) })
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(t.Context()) }()
	stop := sync.OnceFunc(func() {
		server.Stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stop)
	return addr, svc, stop
}

func checkLogs(t *testing.T, tc scenario, logs []byte) {
	t.Helper()
	if bytes.Contains(logs, []byte(marker)) || bytes.Contains(logs, []byte(tc.profile.ClientDNS)) || bytes.Contains(logs, []byte("wrong.test")) {
		t.Fatal("RPC logs exposed private input or peer name")
	}
	var got []string
	for line := range bytes.Lines(logs) {
		var event struct {
			Msg    string `json:"msg"`
			Method string `json:"method"`
			Code   string `json:"code"`
			Trace  string `json:"trace_id"`
			Span   string `json:"span_id"`
			Kind   string `json:"caller_kind"`
			Reason string `json:"access_reason"`
		}
		if json.Unmarshal(line, &event) == nil && event.Msg == "rpc" {
			if (event.Kind != "service" && event.Kind != "delegated") || len(event.Trace) != 32 || len(event.Span) != 16 {
				t.Fatal("missing verified caller kind or RPC correlation")
			}
			got = append(got, event.Method+" "+event.Kind+" "+event.Code+" "+event.Reason)
		}
	}
	healthClaim := "service Unauthenticated delegation_denied"
	if !tc.profile.CheckHealth {
		healthClaim = "service PermissionDenied peer_denied"
	}
	want := []string{
		health.Health_Check_FullMethodName + " service " + tc.check.code.String() + " " + tc.check.reason,
		health.Health_Check_FullMethodName + " " + healthClaim,
		health.Health_List_FullMethodName + " service PermissionDenied peer_denied",
	}
	const lookup = ratesv1.RatesService_GetRate_FullMethodName + " "
	for range unverifiedClaims() {
		want = append(want, lookup+"service "+tc.claim.code.String()+" "+tc.claim.reason)
	}
	want = append(want, lookup+"service "+tc.lookup.code.String()+" "+tc.lookup.reason)
	if tc.profile.GetRate == rpc.RequiresUser {
		want = append(want,
			health.Health_Check_FullMethodName+" service Unauthenticated delegation_denied",
			lookup+"service Unauthenticated delegation_denied",
			lookup+"service Unauthenticated delegation_denied",
			lookup+"service Unauthenticated delegation_denied",
			lookup+"delegated OK allowed",
		)
	}
	if !slices.Equal(got, want) {
		t.Errorf("want completed RPC events %v, got %v", want, got)
	}
}

func newTestTrust(t *testing.T, provider *identitytest.Provider) *identity.Trust {
	t.Helper()
	trust, err := identity.NewTrust(identity.Config{
		Issuer: provider.Issuer, Roots: provider.Roots, Now: provider.Now,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second, MaxBytes: 64 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	return trust
}

func TestNewServerRejectsNilServiceAndInvalidGrant(t *testing.T) {
	dir := t.TempDir()
	if err := mtls.Write(dir, "probe.test"); err != nil {
		t.Fatal(err)
	}
	cfg := local.Server{ListenOn: address(t), MaxConcurrent: 2, MaxBytes: 4096, TimeoutMillis: 1000, ShutdownWaitMillis: 4000}
	tlsCfg := files(dir, "server")

	t.Run("nil_rates", func(t *testing.T) {
		if srv, err := rpc.NewServer(cfg, tlsCfg, rpc.Profile{ClientDNS: "probe.test", CheckHealth: true}, nil); err == nil || srv != nil {
			t.Fatalf("NewServer(nil rates) = (%v, %v), want error", srv, err)
		}
	})

	t.Run("invalid_grant", func(t *testing.T) {
		if srv, err := rpc.NewServer(cfg, tlsCfg, rpc.Profile{ClientDNS: "probe.test", CheckHealth: true, GetRate: rpc.Grant(255)}, &rates{}); err == nil || srv != nil {
			t.Fatalf("NewServer(invalid grant) = (%v, %v), want error", srv, err)
		}
	})

	t.Run("valid_probe_profile", func(t *testing.T) {
		srv, err := rpc.NewServer(cfg, tlsCfg, rpc.Profile{ClientDNS: "probe.test", CheckHealth: true}, &rates{})
		if err != nil || srv == nil {
			t.Fatalf("NewServer(valid probe) = (%v, %v), want server", srv, err)
		}
	})
}

func TestRatesReadinessTracksRequiredKeys(t *testing.T) {
	provider := identitytest.New(t, "gateway-api", "rates-rpc", "rates.read")
	provider.Down(true)
	trust := newTestTrust(t, provider)
	dir := t.TempDir()
	if err := mtls.Write(dir, "gateway.test", "worker.test"); err != nil {
		t.Fatal(err)
	}
	check := func(conn *grpc.ClientConn, want health.HealthCheckResponse_ServingStatus) {
		t.Helper()
		reply, err := health.NewHealthClient(conn).Check(t.Context(), &health.HealthCheckRequest{}, grpc.WaitForReady(true))
		if err != nil || reply.GetStatus() != want {
			t.Fatalf("health = (%v, %v), want %v", reply, err, want)
		}
	}

	workerAddr, _, _ := startRates(t, dir, rpc.Profile{ClientDNS: "worker.test", CheckHealth: true, GetRate: rpc.ServiceOnly, Trust: trust}, nil)
	check(connect(t, workerAddr, dir, "worker.test"), health.HealthCheckResponse_SERVING)
	gatewayAddr, _, _ := startRates(t, dir, rpc.Profile{
		ClientDNS: "gateway.test", CheckHealth: true, GetRate: rpc.RequiresUser,
		Audience: "rates-rpc", DelegatorClientID: "gateway-api", Trust: trust,
	}, nil)
	gateway := connect(t, gatewayAddr, dir, "gateway.test")
	check(gateway, health.HealthCheckResponse_NOT_SERVING)
	token := provider.SignAccess(t, map[string]any{"sub": "admin", "azp": "gateway-api"})
	ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+token))
	lookup := ratesv1.NewRatesServiceClient(gateway)
	req := &ratesv1.GetRateRequest{Tier: new("priority")}
	if _, err := lookup.GetRate(ctx, req); status.Code(err) != codes.Unavailable {
		t.Fatalf("lookup without verification keys = %v, want Unavailable", err)
	}
	provider.Down(false)
	provider.Advance(time.Minute)
	check(gateway, health.HealthCheckResponse_SERVING)
	if got, err := lookup.GetRate(ctx, req); err != nil || got.GetRateBps() != 250 {
		t.Fatalf("lookup with recovered keys = (%v, %v)", got, err)
	}
}

func TestServiceAccess(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	previous := otel.GetTracerProvider()
	traces := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()), sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(traces)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		if err := traces.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	dir := t.TempDir()
	if err := mtls.Write(dir, "probe.test", "gateway.test", "worker.test", "wrong.test"); err != nil {
		t.Fatal(err)
	}
	allowed := outcome{codes.OK, "allowed"}
	denied := outcome{codes.PermissionDenied, "peer_denied"}
	missingUser := outcome{codes.PermissionDenied, "caller_kind_denied"}
	unverified := outcome{codes.Unauthenticated, "delegation_denied"}
	for _, tc := range []scenario{
		{
			name:    "probe",
			profile: rpc.Profile{ClientDNS: "probe.test", CheckHealth: true},
			check:   allowed, claim: denied, lookup: denied,
		},
		{
			name: "gateway",
			profile: rpc.Profile{
				ClientDNS: "gateway.test", CheckHealth: true, GetRate: rpc.RequiresUser,
				Audience: "rates-rpc", DelegatorClientID: "gateway-api",
			},
			check: allowed, claim: unverified, lookup: missingUser, calls: 1,
		},
		{
			name:    "worker",
			profile: rpc.Profile{ClientDNS: "worker.test", GetRate: rpc.ServiceOnly},
			check:   denied, claim: unverified, lookup: allowed, calls: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			profile := tc.profile
			var provider *identitytest.Provider
			if profile.GetRate == rpc.RequiresUser {
				provider = identitytest.New(t, "gateway-api", "rates-rpc", "rates.read")
				profile.Trust = newTestTrust(t, provider)
			}
			recorder.Reset()
			var logs probe.SyncBuffer
			addr, svc, stop := startRates(t, dir, profile, &logs)
			conn := connect(t, addr, dir, profile.ClientDNS)
			healthClient := health.NewHealthClient(conn)
			reply, err := healthClient.Check(t.Context(), &health.HealthCheckRequest{}, grpc.WaitForReady(true))
			if tc.check.code == codes.PermissionDenied {
				if reply != nil || status.Code(err) != codes.PermissionDenied {
					t.Fatalf("worker unexpectedly passed Check: %v %v", reply, err)
				}
			} else if err != nil || reply.GetStatus() != health.HealthCheckResponse_SERVING {
				t.Fatalf("want SERVING, got %v, %v", reply, err)
			}
			claim := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+marker))
			want := codes.Unauthenticated
			if !profile.CheckHealth {
				want = codes.PermissionDenied
			}
			if got, err := healthClient.Check(claim, &health.HealthCheckRequest{}); got != nil || status.Code(err) != want {
				t.Fatalf("health check with application metadata returned %v, want %v", status.Code(err), want)
			}
			if list, err := healthClient.List(t.Context(), &health.HealthListRequest{}); list != nil || status.Code(err) != codes.PermissionDenied {
				t.Fatalf("unexpected List response: %v %v", list, err)
			}
			req := &ratesv1.GetRateRequest{Tier: new("priority")}
			wrong := connect(t, addr, dir, "wrong.test")
			if got, err := ratesv1.NewRatesServiceClient(wrong).GetRate(t.Context(), req); got != nil || status.Code(err) != codes.Unavailable {
				t.Fatalf("want transport rejection, got %v %v", got, err)
			}
			lookup := ratesv1.NewRatesServiceClient(conn)
			for _, md := range unverifiedClaims() {
				want := tc.claim.code
				ctx := metadata.NewOutgoingContext(t.Context(), md)
				var header, trailer metadata.MD
				got, err := lookup.GetRate(ctx, &ratesv1.GetRateRequest{Tier: new(marker)}, grpc.Header(&header), grpc.Trailer(&trailer))
				if got != nil || status.Code(err) != want || status.Convert(err).Message() != want.String() {
					t.Fatalf("expected public %s, got %s", want, status.Code(err))
				}
				public, err := json.Marshal([]metadata.MD{header, trailer})
				if err != nil || strings.Contains(string(public), marker) || strings.Contains(string(public), "_denied") {
					t.Fatal("unsafe response metadata")
				}
			}
			traced := metadata.NewOutgoingContext(t.Context(), metadata.Pairs(
				"traceparent", "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
				"tracestate", "test=1"))
			rate, err := lookup.GetRate(traced, req)
			if tc.lookup.code == codes.OK {
				if err != nil || rate.GetTier() != "priority" || rate.GetRateBps() != 250 {
					t.Fatalf("want service lookup, got %v %v", rate, err)
				}
			} else if rate != nil || status.Code(err) != codes.PermissionDenied {
				t.Fatalf("unexpected business method response: %v %v", rate, err)
			}
			if provider != nil {
				validDelegated := provider.SignAccess(t, map[string]any{
					"sub": "admin", "sid": "sess-1", "aud": "rates-rpc", "client_id": "gateway-api", "azp": "gateway-api",
				})
				delegCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+validDelegated))
				if got, err := healthClient.Check(delegCtx, &health.HealthCheckRequest{}); got != nil || status.Code(err) != codes.Unauthenticated {
					t.Fatalf("ServiceOnly health accepted valid delegated token: %v, %v", got, err)
				}
				for _, bad := range []struct {
					name   string
					claims map[string]any
				}{
					{"wrong_aud", map[string]any{"sub": "admin", "sid": "sess-1", "aud": "other-rpc", "client_id": "gateway-api", "azp": "gateway-api"}},
					{"wrong_azp", map[string]any{"sub": "admin", "sid": "sess-1", "aud": "rates-rpc", "client_id": "gateway-api", "azp": "other-api"}},
					{"missing_sid", map[string]any{"sub": "admin", "sid": nil, "aud": "rates-rpc", "client_id": "gateway-api", "azp": "gateway-api"}},
				} {
					badCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+provider.SignAccess(t, bad.claims)))
					if got, err := lookup.GetRate(badCtx, req); got != nil || status.Code(err) != codes.Unauthenticated {
						t.Fatalf("%s unexpectedly passed: %v, %v", bad.name, got, err)
					}
				}
				got, err := lookup.GetRate(delegCtx, req)
				if err != nil || got.GetTier() != "priority" || got.GetRateBps() != 250 {
					t.Fatalf("valid delegated lookup failed: %v, %v", got, err)
				}
			}
			stop()
			if n := svc.calls.Load(); n != tc.calls {
				t.Errorf("want %d business calls, got %d", tc.calls, n)
			}
			wantSpans := 4 + len(unverifiedClaims())
			if profile.GetRate == rpc.RequiresUser {
				wantSpans += 5
			}
			serverSpans := 0
			for _, span := range recorder.Ended() {
				if span.SpanKind() == trace.SpanKindServer {
					serverSpans++
				}
				text := fmt.Sprint(span.Name(), span.Attributes(), span.Status(), span.Events())
				if strings.Contains(text, marker) || strings.Contains(text, "127.0.0.1") || strings.Contains(text, "net.peer.") {
					t.Fatalf("unsafe RPC span: %s", text)
				}
			}
			if serverSpans != wantSpans {
				t.Errorf("want %d server spans, got %d", wantSpans, serverSpans)
			}
			checkLogs(t, tc, []byte(logs.String()))
		})
	}
}
