package integration_test

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	rpc "example.com/backend/examples/rpc/access"
	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/oidc"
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
	quiet                bool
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

func serve(t *testing.T, addr, dir string, tc scenario) {
	t.Helper()
	cfg := local.Server{ListenOn: addr, MaxConcurrent: 2, MaxBytes: 4096, TimeoutMillis: 1000, ShutdownWaitMillis: 4000}
	profile := tc.profile
	if issuer := os.Getenv("TEST_RPC_ISSUER"); issuer != "" {
		caPEM, err := os.ReadFile(filepath.Join(dir, "oidc-ca.pem"))
		if err != nil {
			t.Fatal(err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(caPEM) {
			t.Fatal("invalid oidc CA")
		}
		trust, err := identity.NewTrust(identity.Config{
			Issuer: issuer, Roots: roots,
			RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second, MaxBytes: 64 << 10,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer trust.Close()
		profile.Trust = trust
	}
	s := &rates{expectDelegate: profile.GetRate == rpc.RequiresUser}
	server, err := rpc.NewServer(cfg, files(dir, "server"), profile, s)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	recorder := tracetest.NewSpanRecorder()
	if tc.quiet {
		logx.SetLevel(logx.ErrorLevel)
	} else {
		provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
		otel.SetTracerProvider(provider)
		defer func() {
			if err := provider.Shutdown(t.Context()); err != nil {
				t.Error(err)
			}
		}()
	}
	if err := server.Serve(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := s.calls.Load(); n != tc.calls {
		t.Errorf("want %d business calls, got %d", tc.calls, n)
	}
	spans := recorder.Ended()
	wantSpans := 4 + len(unverifiedClaims())
	if profile.GetRate == rpc.RequiresUser {
		wantSpans += 5
	}
	if !tc.quiet && len(spans) != wantSpans {
		t.Errorf("want %d server spans, got %d", wantSpans, len(spans))
	}
	for _, span := range spans {
		text := fmt.Sprint(span.Name(), span.Attributes(), span.Status(), span.Events())
		if strings.Contains(text, marker) || strings.Contains(text, "127.0.0.1") || strings.Contains(text, "net.peer.") {
			t.Fatalf("unsafe RPC span: %s", text)
		}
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

func start(t *testing.T, addr, dir, issuer string, tc scenario) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestServiceAccess$/^"+tc.name+"$")
	cmd.Env = append(os.Environ(), "TEST_RPC_ADDRESS="+addr, "TEST_RPC_DIR="+dir, "TEST_RPC_ISSUER="+issuer)
	var logs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &logs, &logs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Error(err)
		}
		guard := time.AfterFunc(5*time.Second, func() { cmd.Process.Kill() })
		defer guard.Stop()
		if err := cmd.Wait(); err != nil {
			t.Fatalf("RPC process failed: %v\n%s", err, logs.String())
		}
		checkLogs(t, tc, logs.Bytes())
	})
}

func checkLogs(t *testing.T, tc scenario, logs []byte) {
	t.Helper()
	if bytes.Contains(logs, []byte(marker)) || bytes.Contains(logs, []byte(tc.profile.ClientDNS)) || bytes.Contains(logs, []byte("wrong.test")) {
		t.Fatal("RPC logs exposed private input or peer name")
	}
	var got []string
	for line := range bytes.Lines(logs) {
		var event struct {
			Content string `json:"content"`
			Method  string `json:"method"`
			Code    string `json:"code"`
			Trace   string `json:"trace"`
			Span    string `json:"span"`
			Kind    string `json:"caller_kind"`
			Reason  string `json:"access_reason"`
		}
		if json.Unmarshal(line, &event) == nil && event.Content == "rpc" {
			if (event.Kind != "service" && event.Kind != "delegated") || len(event.Trace) != 32 || len(event.Span) != 16 {
				t.Fatal("missing verified caller kind or RPC correlation")
			}
			got = append(got, event.Method+" "+event.Kind+" "+event.Code+" "+event.Reason)
		}
	}
	var want []string
	if !tc.quiet {
		healthClaim := "service Unauthenticated delegation_denied"
		if !tc.profile.CheckHealth {
			healthClaim = "service PermissionDenied peer_denied"
		}
		want = []string{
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
	}
	if !slices.Equal(got, want) {
		t.Errorf("want completed RPC events %v, got %v", want, got)
	}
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

func TestRatesReadinessTracksRequiredKeys(t *testing.T) {
	provider := identitytest.New(t, "gateway-api", "rates-rpc", "rates.read")
	provider.Down(true)
	trust, err := identity.NewTrust(identity.Config{
		Issuer: provider.Issuer, Roots: provider.Roots, Now: provider.Now,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second, MaxBytes: 64 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	dir := t.TempDir()
	if err := mtls.Write(dir, "gateway.test", "worker.test"); err != nil {
		t.Fatal(err)
	}
	startRates := func(profile rpc.Profile) *grpc.ClientConn {
		t.Helper()
		addr := address(t)
		cfg := local.Server{ListenOn: addr, MaxConcurrent: 2, MaxBytes: 4096, TimeoutMillis: 1000, ShutdownWaitMillis: 4000}
		server, err := rpc.NewServer(cfg, files(dir, "server"), profile, &rates{expectDelegate: profile.GetRate == rpc.RequiresUser})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- server.Serve(t.Context()) }()
		t.Cleanup(func() {
			server.Stop()
			if err := <-done; err != nil {
				t.Error(err)
			}
		})
		return connect(t, addr, dir, profile.ClientDNS)
	}
	check := func(conn *grpc.ClientConn, want health.HealthCheckResponse_ServingStatus) {
		t.Helper()
		reply, err := health.NewHealthClient(conn).Check(t.Context(), &health.HealthCheckRequest{}, grpc.WaitForReady(true))
		if err != nil || reply.GetStatus() != want {
			t.Fatalf("health = (%v, %v), want %v", reply, err, want)
		}
	}

	worker := startRates(rpc.Profile{ClientDNS: "worker.test", CheckHealth: true, GetRate: rpc.ServiceOnly, Trust: trust})
	check(worker, health.HealthCheckResponse_SERVING)
	gateway := startRates(rpc.Profile{
		ClientDNS: "gateway.test", CheckHealth: true, GetRate: rpc.RequiresUser,
		Audience: "rates-rpc", DelegatorClientID: "gateway-api", Trust: trust,
	})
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
	if os.Getenv("TEST_RPC_ADDRESS") == "" {
		previous := otel.GetTracerProvider()
		clientTraces := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
		otel.SetTracerProvider(clientTraces)
		t.Cleanup(func() {
			otel.SetTracerProvider(previous)
			if err := clientTraces.Shutdown(context.Background()); err != nil {
				t.Error(err)
			}
		})
	}
	allowed := outcome{codes.OK, "allowed"}
	denied := outcome{codes.PermissionDenied, "peer_denied"}
	missingUser := outcome{codes.PermissionDenied, "caller_kind_denied"}
	unverified := outcome{codes.Unauthenticated, "delegation_denied"}
	probe := rpc.Profile{ClientDNS: "probe.test", CheckHealth: true, GetRate: rpc.Grant(255)}
	gateway := rpc.Profile{ClientDNS: "gateway.test", CheckHealth: true, GetRate: rpc.RequiresUser, Audience: "rates-rpc", DelegatorClientID: "gateway-api"}
	worker := rpc.Profile{ClientDNS: "worker.test", GetRate: rpc.ServiceOnly}
	for _, tc := range []scenario{
		{name: "probe", profile: probe, check: allowed, claim: denied, lookup: denied},
		{name: "gateway", profile: gateway, check: allowed, claim: unverified, lookup: missingUser, calls: 1},
		{name: "worker", profile: worker, check: denied, claim: unverified, lookup: allowed, calls: 1},
		{name: "loggingDisabled", profile: worker, check: denied, claim: unverified, lookup: allowed, calls: 1, quiet: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if addr := os.Getenv("TEST_RPC_ADDRESS"); addr != "" {
				serve(t, addr, os.Getenv("TEST_RPC_DIR"), tc)
				return
			}
			t.Parallel()
			client := tc.profile.ClientDNS
			dir := t.TempDir()
			if err := mtls.Write(dir, client, "wrong.test"); err != nil {
				t.Fatal(err)
			}
			var provider *identitytest.Provider
			var issuerURL string
			if tc.profile.GetRate == rpc.RequiresUser {
				provider = identitytest.New(t, "gateway-api", "rates-rpc", "rates.read")
				issuerURL = provider.Issuer
				if err := os.WriteFile(filepath.Join(dir, "oidc-ca.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: provider.Certificate().Raw}), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			addr := address(t)
			start(t, addr, dir, issuerURL, tc)
			conn := connect(t, addr, dir, client)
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
			if !tc.profile.CheckHealth {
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
				for name, claims := range map[string]map[string]any{
					"wrong_aud":   {"sub": "admin", "sid": "sess-1", "aud": "other-rpc", "client_id": "gateway-api", "azp": "gateway-api"},
					"wrong_azp":   {"sub": "admin", "sid": "sess-1", "aud": "rates-rpc", "client_id": "gateway-api", "azp": "other-api"},
					"missing_sid": {"sub": "admin", "sid": nil, "aud": "rates-rpc", "client_id": "gateway-api", "azp": "gateway-api"},
				} {
					badCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+provider.SignAccess(t, claims)))
					if got, err := lookup.GetRate(badCtx, req); got != nil || status.Code(err) != codes.Unauthenticated {
						t.Fatalf("%s unexpectedly passed: %v, %v", name, got, err)
					}
				}
				got, err := lookup.GetRate(delegCtx, req)
				if err != nil || got.GetTier() != "priority" || got.GetRateBps() != 250 {
					t.Fatalf("valid delegated lookup failed: %v, %v", got, err)
				}
			}
		})
	}
}
