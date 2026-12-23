package peer

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/runtime"
)

func certificates(t *testing.T, now time.Time) string {
	t.Helper()
	dir := t.TempDir()
	write := func(name, kind string, data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var ca *x509.Certificate
	var signer ed25519.PrivateKey
	for i, name := range []string{"ca", "server", "quotes.test", "legacy"} {
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		cert := &x509.Certificate{
			SerialNumber: big.NewInt(int64(i) + 1), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		}
		switch name {
		case "ca":
			cert.IsCA, cert.BasicConstraintsValid, cert.KeyUsage = true, true, x509.KeyUsageCertSign
			ca, signer = cert, key
		case "server":
			cert.DNSNames, cert.ExtKeyUsage = []string{"server.test"}, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		default:
			cert.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
			if name != "legacy" {
				cert.DNSNames = []string{name}
			}
		}
		raw, err := x509.CreateCertificate(rand.Reader, cert, ca, pub, signer)
		if err != nil {
			t.Fatal(err)
		}
		write(name+".pem", "CERTIFICATE", raw)
		if name != "ca" {
			der, err := x509.MarshalPKCS8PrivateKey(key)
			if err != nil {
				t.Fatal(err)
			}
			write(name+".key", "PRIVATE KEY", der)
		}
	}
	return dir
}

func TestTLSRequiresTrustBeforeStartup(t *testing.T) {
	dir := certificates(t, time.Now())
	c := local.Server{ListenOn: "[::]:8443", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000}
	p := local.Peer{Target: "rates.test:8444", TimeoutMillis: 250}
	caller := rpcclient.Caller{ListenOn: c.ListenOn, TimeoutMillis: c.TimeoutMillis, MaxBytes: c.MaxBytes}
	target := rpcclient.Target{Target: p.Target, TimeoutMillis: p.TimeoutMillis}
	for _, offset := range []time.Duration{-2 * time.Hour, 2 * time.Hour} {
		expired := certificates(t, time.Now().Add(offset))
		trust := TLS{CAFile: expired + "/ca.pem", CertFile: dir + "/quotes.test.pem", KeyFile: dir + "/quotes.test.key"}
		if conn, err := rpcclient.ConnectTLS("rates", caller, target, trust, "server.test"); err == nil || conn != nil {
			if conn != nil {
				conn.Close()
			}
			t.Errorf("accepted client with only a CA offset by %v", offset)
		}
		trust = TLS{CAFile: dir + "/ca.pem", CertFile: expired + "/server.pem", KeyFile: expired + "/server.key"}
		if server, err := NewTLSServer("rates", c, trust, []string{"quotes.test"}, func(*grpc.Server) {}); err == nil || server != nil {
			t.Errorf("accepted server offset %v", offset)
		}
		trust.CertFile, trust.KeyFile = expired+"/quotes.test.pem", expired+"/quotes.test.key"
		if conn, err := rpcclient.ConnectTLS("rates", caller, target, trust, "server.test"); err == nil || conn != nil {
			t.Errorf("accepted client offset %v", offset)
		}
	}
	bad := c
	bad.MaxConcurrent = 0
	trust := TLS{CAFile: dir + "/ca.pem", CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"}
	if server, err := NewTLSServer("rates", bad, trust, []string{"quotes.test"}, func(*grpc.Server) {}); err == nil || server != nil {
		t.Fatal("invalid TLS server accepted")
	}
	trust.CertFile, trust.KeyFile = dir+"/quotes.test.pem", dir+"/quotes.test.key"
	badCaller := rpcclient.Caller{ListenOn: bad.ListenOn, TimeoutMillis: bad.TimeoutMillis, MaxBytes: 0}
	if conn, err := rpcclient.ConnectTLS("rates", badCaller, target, trust, "server.test"); err == nil || conn != nil {
		t.Fatal("invalid caller accepted")
	}
	if conn, err := rpcclient.ConnectTLS("rates", caller, rpcclient.Target{Target: p.Target, TimeoutMillis: 1000}, trust, "server.test"); err == nil || conn != nil {
		t.Fatal("missing caller reserve accepted")
	}
	for _, role := range []string{"server", "quotes.test"} {
		files := func(name string) TLS {
			return TLS{
				CAFile:   filepath.Join(dir, "ca.pem"),
				CertFile: filepath.Join(dir, name+".pem"),
				KeyFile:  filepath.Join(dir, name+".key"),
			}
		}
		wrongUsage := "server"
		usage := x509.ExtKeyUsageClientAuth
		if role == "server" {
			wrongUsage = "quotes.test"
			usage = x509.ExtKeyUsageServerAuth
		}
		if _, err := files(role).Credentials([]string{"peer.test"}, usage); err != nil {
			t.Fatalf("valid %s credentials rejected: %v", role, err)
		}
		for _, invalid := range []struct {
			name string
			edit func(*TLS, *string)
		}{
			{"missingName", func(_ *TLS, name *string) { *name = "" }},
			{"wildcard", func(_ *TLS, name *string) { *name = "*.test" }},
			{"missingCA", func(f *TLS, _ *string) { f.CAFile = filepath.Join(dir, "missing") }},
			{"invalidCA", func(f *TLS, _ *string) { f.CAFile = f.KeyFile }},
			{"leafAsCA", func(f *TLS, _ *string) { f.CAFile = f.CertFile }},
			{"missingKey", func(f *TLS, _ *string) { f.KeyFile = "" }},
			{"mismatch", func(f *TLS, _ *string) { f.CertFile = f.CAFile }},
			{"missingSAN", func(f *TLS, _ *string) { *f = files("legacy") }},
			{"wrongUsage", func(f *TLS, _ *string) { *f = files(wrongUsage) }},
		} {
			t.Run(role+"/"+invalid.name, func(t *testing.T) {
				trust, identity := files(role), "peer.test"
				invalid.edit(&trust, &identity)
				var err error
				if role == "server" {
					_, err = NewTLSServer("rates", c, trust, []string{identity}, func(*grpc.Server) {})
				} else {
					conn, openErr := rpcclient.ConnectTLS("rates", caller, target, trust, identity)
					if conn != nil {
						conn.Close()
					}
					err = openErr
				}
				if err == nil || strings.Contains(err.Error(), dir) {
					t.Errorf("expected safe startup refusal, got %v", err)
				}
			})
		}
	}
	serverTrust := TLS{CAFile: dir + "/ca.pem", CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"}
	for _, peers := range [][]string{nil, {}, {"quotes.test", "quotes.test"}, {"quotes.test", "*.test"}} {
		if server, err := NewTLSServer("rates", c, serverTrust, peers, func(*grpc.Server) {}); err == nil || server != nil {
			t.Errorf("accepted invalid peer list %v", peers)
		}
	}
	workerTrust := TLS{CAFile: dir + "/ca.pem", CertFile: dir + "/quotes.test.pem", KeyFile: dir + "/quotes.test.key"}
	conn, err := rpcclient.ConnectWorkerTLS("invitations", 4096, target, workerTrust, "server.test")
	if err != nil {
		t.Fatalf("ConnectWorkerTLS rejected valid worker client: %v", err)
	}
	_ = conn.Close()
	for _, tc := range []struct {
		name       string
		peerName   string
		maxBytes   int64
		peer       rpcclient.Target
		serverName string
	}{
		{"badName", "Bad", 4096, target, "server.test"},
		{"smallBytes", "invitations", 128, target, "server.test"},
		{"largeBytes", "invitations", 2 << 20, target, "server.test"},
		{"badTarget", "invitations", 4096, rpcclient.Target{Target: "not-an-endpoint", TimeoutMillis: 500}, "server.test"},
		{"shortTimeout", "invitations", 4096, rpcclient.Target{Target: p.Target, TimeoutMillis: 99}, "server.test"},
		{"longTimeout", "invitations", 4096, rpcclient.Target{Target: p.Target, TimeoutMillis: 20000}, "server.test"},
		{"wildcardServer", "invitations", 4096, target, "*.test"},
	} {
		t.Run("worker/"+tc.name, func(t *testing.T) {
			if badConn, err := rpcclient.ConnectWorkerTLS(tc.peerName, tc.maxBytes, tc.peer, workerTrust, tc.serverName); err == nil || badConn != nil {
				if badConn != nil {
					_ = badConn.Close()
				}
				t.Fatalf("ConnectWorkerTLS accepted invalid %s", tc.name)
			}
		})
	}
}

func writeMultiPeerCerts(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()
	write := func(name, kind string, data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var ca *x509.Certificate
	var signer ed25519.PrivateKey
	specs := []struct {
		name string
		sans []string
		eku  x509.ExtKeyUsage
	}{
		{"ca", nil, 0},
		{"server", []string{"server.test"}, x509.ExtKeyUsageServerAuth},
		{"portal.test", []string{"portal.test", "extra.unrelated.test"}, x509.ExtKeyUsageClientAuth},
		{"probe.test", []string{"probe.test"}, x509.ExtKeyUsageClientAuth},
		{"both.test", []string{"portal.test", "probe.test"}, x509.ExtKeyUsageClientAuth},
		{"other.test", []string{"other.test"}, x509.ExtKeyUsageClientAuth},
	}
	for i, spec := range specs {
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		cert := &x509.Certificate{
			SerialNumber: big.NewInt(int64(i) + 1),
			NotBefore:    now.Add(-time.Minute),
			NotAfter:     now.Add(time.Hour),
			DNSNames:     spec.sans,
		}
		if spec.name == "ca" {
			cert.IsCA, cert.BasicConstraintsValid, cert.KeyUsage = true, true, x509.KeyUsageCertSign
			ca, signer = cert, key
		} else {
			cert.KeyUsage = x509.KeyUsageDigitalSignature
			cert.ExtKeyUsage = []x509.ExtKeyUsage{spec.eku}
		}
		raw, err := x509.CreateCertificate(rand.Reader, cert, ca, pub, signer)
		if err != nil {
			t.Fatal(err)
		}
		write(spec.name+".pem", "CERTIFICATE", raw)
		if spec.name != "ca" {
			der, err := x509.MarshalPKCS8PrivateKey(key)
			if err != nil {
				t.Fatal(err)
			}
			write(spec.name+".key", "PRIVATE KEY", der)
		}
	}
	return dir
}

func TestMultiPeerTLSIdentifiesEachAllowedPeerAndRejectsAmbiguity(t *testing.T) {
	if addr := os.Getenv("TEST_MULTIPEER_ADDR"); addr != "" {
		dir := os.Getenv("TEST_MULTIPEER_DIR")
		files := TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, "server.pem"),
			KeyFile:  filepath.Join(dir, "server.key"),
		}
		allowed := []string{"portal.test", "probe.test"}
		c := local.Server{ListenOn: addr, TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 4000}
		var mu sync.Mutex
		var seen []string
		server, err := NewTLSServer("multi", c, files, allowed, func(*grpc.Server) {}, WithUnaryInterceptors(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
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
		defer server.Stop()
		if err := server.Serve(t.Context()); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		got := append([]string(nil), seen...)
		mu.Unlock()
		if !slices.Equal(got, []string{"portal.test", "probe.test", "portal.test", "portal.test"}) {
			t.Fatalf("verified identities = %v, want [portal.test probe.test portal.test portal.test]", got)
		}
		return
	}
	if id, ok := Identity(t.Context()); ok || id != "" {
		t.Fatalf("empty context returned identity %q, %t", id, ok)
	}
	if _, ok := rpctls.MatchPeer(tls.ConnectionState{Version: tls.VersionTLS12}, []string{"portal.test"}); ok {
		t.Fatal("matchPeer accepted TLS 1.2")
	}
	dir := writeMultiPeerCerts(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()

	cmd := exec.Command(os.Args[0], "-test.run=^TestMultiPeerTLSIdentifiesEachAllowedPeerAndRejectsAmbiguity$")
	cmd.Env = append(os.Environ(), "TEST_MULTIPEER_ADDR="+addr, "TEST_MULTIPEER_DIR="+dir)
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
			t.Fatalf("multi-peer server failed: %v\n%s", err, logs.String())
		}
	})

	dial := func(role string) *grpc.ClientConn {
		t.Helper()
		clientCfg := rpcclient.Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096}
		files := TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, role+".pem"),
			KeyFile:  filepath.Join(dir, role+".key"),
		}
		conn, err := rpcclient.ConnectTLS("multi", clientCfg, rpcclient.Target{Target: addr, TimeoutMillis: 3000}, files, "server.test")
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
	workerFiles := TLS{
		CAFile:   filepath.Join(dir, "ca.pem"),
		CertFile: filepath.Join(dir, "portal.test.pem"),
		KeyFile:  filepath.Join(dir, "portal.test.key"),
	}
	workerConn, err := rpcclient.ConnectWorkerTLS("invitations", 4096, rpcclient.Target{Target: addr, TimeoutMillis: 100}, workerFiles, "server.test")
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
	if AllowedMetadata(metadata.Pairs("authorization", "Bearer x"), false) {
		t.Fatal("AllowedMetadata accepted authorization when forbidden")
	}
	if AllowedMetadata(metadata.Pairs("x-custom", "1"), true) {
		t.Fatal("AllowedMetadata accepted unknown header")
	}
}

func TestRPCTLSRejectsSystemCAAndUnusableDNSNames(t *testing.T) {
	dir := certificates(t, time.Now())
	caPEM, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}

	t.Run("system_ca_even_if_file_exists", func(t *testing.T) {
		work := t.TempDir()
		if err := os.WriteFile(filepath.Join(work, "system"), caPEM, 0o600); err != nil {
			t.Fatal(err)
		}
		t.Chdir(work)
		files := TLS{
			CAFile:   "system",
			CertFile: filepath.Join(dir, "server.pem"),
			KeyFile:  filepath.Join(dir, "server.key"),
		}
		if creds, err := files.Credentials([]string{"quotes.test"}, x509.ExtKeyUsageServerAuth); err == nil || creds != nil {
			t.Fatalf("Credentials accepted CAFile=system: creds=%v err=%v", creds, err)
		}
	})

	t.Run("wildcard_and_noncanonical_leaf_sans", func(t *testing.T) {
		now := time.Now()
		caPub, caKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		caTmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(1),
			NotBefore:             now.Add(-time.Minute),
			NotAfter:              now.Add(time.Hour),
			IsCA:                  true,
			BasicConstraintsValid: true,
			KeyUsage:              x509.KeyUsageCertSign,
		}
		caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caPub, caKey)
		if err != nil {
			t.Fatal(err)
		}
		caCert, err := x509.ParseCertificate(caDER)
		if err != nil {
			t.Fatal(err)
		}
		outDir := t.TempDir()
		caPath := filepath.Join(outDir, "ca.pem")
		if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name string
			sans []string
			ok   bool
		}{
			{"wildcard_only", []string{"*.backend.internal"}, false},
			{"uppercase_only", []string{"SERVER.TEST"}, false},
			{"mixed_wildcard_and_canonical", []string{"*.backend.internal", "server.test"}, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				leafPub, leafKey, err := ed25519.GenerateKey(rand.Reader)
				if err != nil {
					t.Fatal(err)
				}
				leafTmpl := &x509.Certificate{
					SerialNumber: big.NewInt(2),
					NotBefore:    now.Add(-time.Minute),
					NotAfter:     now.Add(time.Hour),
					DNSNames:     tc.sans,
					KeyUsage:     x509.KeyUsageDigitalSignature,
					ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
				}
				leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, leafPub, caKey)
				if err != nil {
					t.Fatal(err)
				}
				keyDER, err := x509.MarshalPKCS8PrivateKey(leafKey)
				if err != nil {
					t.Fatal(err)
				}
				certPath := filepath.Join(outDir, tc.name+".pem")
				keyPath := filepath.Join(outDir, tc.name+".key")
				if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
					t.Fatal(err)
				}
				creds, err := (TLS{CAFile: caPath, CertFile: certPath, KeyFile: keyPath}).Credentials([]string{"quotes.test"}, x509.ExtKeyUsageServerAuth)
				if tc.ok && (err != nil || creds == nil) {
					t.Fatalf("expected valid creds, got (%v, %v)", creds, err)
				}
				if !tc.ok && (err == nil || creds != nil) {
					t.Fatalf("expected refusal for %v, got (%v, %v)", tc.sans, creds, err)
				}
			})
		}
	})
}
