package peer

import (
	"context"
	"crypto/x509"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zeromicro/go-zero/core/logx/logtest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/runtime"
)

func TestNewTLSServerValidatesConfigAndTLS(t *testing.T) {
	dir := peertest.WriteStandardPKI(t, time.Now(), "quotes.test")
	c := local.Server{ListenOn: "[::]:8443", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000}
	trust := peertest.TLSFiles(dir, "server")
	bad := c
	bad.MaxConcurrent = 0
	if server, err := NewTLSServer("rates", bad, trust, []string{"quotes.test"}, func(*grpc.Server) {}); err == nil || server != nil {
		t.Fatal("invalid TLS server config accepted")
	}
	for _, peers := range [][]string{nil, {}, {"quotes.test", "quotes.test"}, {"quotes.test", "*.test"}} {
		if server, err := NewTLSServer("rates", c, trust, peers, func(*grpc.Server) {}); err == nil || server != nil {
			t.Errorf("accepted invalid peer list %v", peers)
		}
	}
	missingCA := trust
	missingCA.CAFile = filepath.Join(dir, "missing.pem")
	if server, err := NewTLSServer("rates", c, missingCA, []string{"quotes.test"}, func(*grpc.Server) {}); err == nil || server != nil || strings.Contains(err.Error(), dir) {
		t.Fatalf("expected safe refusal for missing CA, got (%v, %v)", server, err)
	}
}

func TestMultiPeerTLSIdentifiesEachAllowedPeerAndRejectsAmbiguity(t *testing.T) {
	logtest.Discard(t)
	if id, ok := Identity(t.Context()); ok || id != "" {
		t.Fatalf("empty context returned identity %q, %t", id, ok)
	}

	dir := peertest.WritePKI(t, time.Now(),
		peertest.CertSpec{Name: "server", SANs: []string{"server.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}},
		peertest.CertSpec{Name: "portal.test", SANs: []string{"portal.test", "extra.unrelated.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		peertest.CertSpec{Name: "probe.test", SANs: []string{"probe.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		peertest.CertSpec{Name: "both.test", SANs: []string{"portal.test", "probe.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		peertest.CertSpec{Name: "other.test", SANs: []string{"other.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
	)
	addr := freeTestAddr(t)
	allowed := []string{"portal.test", "probe.test"}
	var mu sync.Mutex
	var seen []string
	server, err := NewTLSServer("multi", local.Server{
		ListenOn: addr, TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 4000,
	}, peertest.TLSFiles(dir, "server"), allowed, func(*grpc.Server) {}, WithUnaryInterceptors(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		id, ok := Identity(ctx)
		if !ok {
			return nil, status.Error(codes.PermissionDenied, "missing identity")
		}
		mu.Lock()
		seen = append(seen, id)
		mu.Unlock()
		return handle(ctx, req)
	}))
	if err != nil {
		t.Fatal(err)
	}
	allowed[0] = "other.test"

	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(t.Context()) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-serveDone; err != nil {
			t.Error(err)
		}
	})

	dial := func(role string) *grpc.ClientConn {
		t.Helper()
		clientCfg := rpcclient.Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096}
		conn, err := rpcclient.ConnectTLS("multi", clientCfg, rpcclient.Target{Target: addr, TimeoutMillis: 3000}, peertest.TLSFiles(dir, role), "server.test")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	for _, role := range []string{"portal.test", "probe.test"} {
		resp, err := health.NewHealthClient(dial(role)).Check(t.Context(), &health.HealthCheckRequest{}, grpc.WaitForReady(true))
		if err != nil || resp.GetStatus() != health.HealthCheckResponse_SERVING {
			t.Fatalf("%s health check failed: %v, %v", role, resp, err)
		}
	}
	workerConn, err := rpcclient.ConnectWorkerTLS("invitations", 4096, rpcclient.Target{Target: addr, TimeoutMillis: 1000}, peertest.TLSFiles(dir, "portal.test"), "server.test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = workerConn.Close() })
	if resp, err := health.NewHealthClient(workerConn).Check(t.Context(), &health.HealthCheckRequest{}, grpc.WaitForReady(true)); err != nil || resp.GetStatus() != health.HealthCheckResponse_SERVING {
		t.Fatalf("worker warm health check failed: %v, %v", resp, err)
	}
	shortCtx, stopShort := context.WithTimeout(t.Context(), 45*time.Millisecond)
	resp, err := health.NewHealthClient(workerConn).Check(shortCtx, &health.HealthCheckRequest{})
	stopShort()
	if err != nil || resp.GetStatus() != health.HealthCheckResponse_SERVING {
		t.Fatalf("worker client with 45ms parent deadline failed (unexpected CallerReserve subtraction): %v, %v", resp, err)
	}
	for _, rejected := range []string{"other.test", "both.test"} {
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		resp, err := health.NewHealthClient(dial(rejected)).Check(ctx, &health.HealthCheckRequest{})
		cancel()
		if resp != nil || status.Code(err) != codes.Unavailable {
			t.Fatalf("%s unexpectedly succeeded: %v, %v", rejected, resp, err)
		}
	}

	mu.Lock()
	got := slices.Clone(seen)
	mu.Unlock()
	if !slices.Equal(got, []string{"portal.test", "probe.test", "portal.test", "portal.test"}) {
		t.Fatalf("verified identities = %v, want [portal.test probe.test portal.test portal.test]", got)
	}
}

func TestServiceOnlyInterceptor(t *testing.T) {
	const allowedMethod = "/example.v1.Service/Lookup"
	for _, bad := range []struct {
		name    string
		peers   []string
		methods []string
	}{
		{"no_peers", nil, []string{allowedMethod}},
		{"no_methods", []string{"worker.test"}, nil},
		{"bad_method", []string{"worker.test"}, []string{"no-leading-slash"}},
		{"dup_method", []string{"worker.test"}, []string{allowedMethod, allowedMethod}},
	} {
		t.Run("invalid/"+bad.name, func(t *testing.T) {
			if _, err := ServiceOnlyInterceptor(bad.peers, bad.methods); err == nil {
				t.Fatalf("accepted invalid config %s", bad.name)
			}
		})
	}
	interceptor, err := ServiceOnlyInterceptor([]string{"worker.test"}, []string{allowedMethod})
	if err != nil {
		t.Fatal(err)
	}
	info := &grpc.UnaryServerInfo{FullMethod: allowedMethod}
	called := false
	next := func(context.Context, any) (any, error) {
		called = true
		return "ok", nil
	}
	authed := context.WithValue(t.Context(), identityKey{}, "worker.test")
	cleanMD := metadata.NewIncomingContext(authed, metadata.Pairs(
		":authority", "server.test",
		"content-type", "application/grpc",
		"traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"tracestate", "congo=t61rcWkgMzE",
	))
	if reply, err := interceptor(cleanMD, nil, info, next); err != nil || reply != "ok" || !called {
		t.Fatalf("valid ServiceOnly call failed: reply=%v err=%v called=%v", reply, err, called)
	}

	for _, tc := range []struct {
		name   string
		ctx    context.Context
		method string
		want   codes.Code
	}{
		{"missing_identity", t.Context(), allowedMethod, codes.PermissionDenied},
		{"unlisted_peer", context.WithValue(t.Context(), identityKey{}, "other.test"), allowedMethod, codes.PermissionDenied},
		{"unlisted_method", authed, "/example.v1.Service/Other", codes.PermissionDenied},
		{"authorization_header", metadata.NewIncomingContext(authed, metadata.Pairs("authorization", "Bearer token")), allowedMethod, codes.Unauthenticated},
		{"extra_metadata", metadata.NewIncomingContext(authed, metadata.Pairs("x-extra", "1")), allowedMethod, codes.Unauthenticated},
	} {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			called = false
			if _, err := interceptor(tc.ctx, nil, &grpc.UnaryServerInfo{FullMethod: tc.method}, next); status.Code(err) != tc.want || called {
				t.Fatalf("%s: err=%v called=%v, want %v", tc.name, err, called, tc.want)
			}
		})
	}
	if !AllowedMetadata(metadata.Pairs("authorization", "Bearer x"), true) {
		t.Fatal("AllowedMetadata rejected authorization when allowed")
	}
	if AllowedMetadata(metadata.Pairs("x-custom", "1"), true) {
		t.Fatal("AllowedMetadata accepted unknown header")
	}
}
