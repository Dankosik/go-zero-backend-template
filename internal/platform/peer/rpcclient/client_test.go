package rpcclient

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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
	"golang.org/x/net/dns/dnsmessage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/peer/rpctls"
)

func TestClientReservesTimeForCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := logtest.NewCollector(t)
		call := callBudget("rates", 400*time.Millisecond, true)
		for _, tc := range []struct{ parent, want time.Duration }{
			{time.Second, 400 * time.Millisecond},
			{425 * time.Millisecond, 375 * time.Millisecond},
			{350 * time.Millisecond, 300 * time.Millisecond},
			{200 * time.Millisecond, 150 * time.Millisecond},
			{100 * time.Millisecond, 50 * time.Millisecond},
			{CallerReserve + time.Nanosecond, time.Nanosecond},
			{50 * time.Millisecond, 0},
			{10 * time.Millisecond, 0},
		} {
			logs.Reset()
			parent, cancel := context.WithTimeout(t.Context(), tc.parent)
			var budget time.Duration
			err := call(parent, "/rates.v1.RatesService/GetRate", nil, nil, nil, func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				deadline, ok := ctx.Deadline()
				if !ok || tc.want == 0 {
					t.Fatal("sent a request without a budget")
				}
				budget = time.Until(deadline)
				<-ctx.Done()
				return nil
			})
			if budget != tc.want || status.Code(err) != codes.DeadlineExceeded || parent.Err() != nil {
				t.Errorf("parent %s: budget %s, error %v, parent error %v", tc.parent, budget, err, parent.Err())
			}
			var event struct {
				Content, Peer, Outcome string
				RPCMethod              string `json:"rpc_method"`
				Code                   string `json:"grpc_code"`
			}
			if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
				t.Fatalf("missing client log: %v (%s)", err, logs.String())
			}
			wantOutcome := "timeout"
			if tc.want == 0 {
				wantOutcome = "budget_exhausted"
			}
			if event.Content != "rpc client" || event.Peer != "rates" || event.RPCMethod != "/rates.v1.RatesService/GetRate" || event.Outcome != wantOutcome || event.Code != codes.DeadlineExceeded.String() {
				t.Errorf("parent %s: got log %+v, want outcome %s", tc.parent, event, wantOutcome)
			}
			cancel()
		}
		logs.Reset()
		parent, cancel := context.WithTimeout(t.Context(), CallerReserve)
		cancel()
		err := call(parent, "/rates.v1.RatesService/GetRate", nil, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			t.Fatal("sent a canceled request")
			return nil
		})
		if status.Code(err) != codes.Canceled || !strings.Contains(logs.String(), `"outcome":"canceled"`) {
			t.Errorf("canceled at the reserve boundary: %v %s", err, logs.String())
		}
	})
}

func TestClientReservedStage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logtest.Discard(t)
		call := callBudget("catalog", time.Second, true)
		check := func(ctx context.Context, want time.Duration) {
			t.Helper()
			var got time.Duration
			err := call(ctx, "", nil, nil, nil, func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				end, _ := ctx.Deadline()
				got = time.Until(end)
				return nil
			})
			if err != nil || got != want {
				t.Errorf("got %s, %v, want %s", got, err, want)
			}
		}

		parent, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		stage, finish := WithReserve(parent, 300*time.Millisecond)
		defer finish()
		check(stage, 700*time.Millisecond)
		preview, stop := context.WithTimeout(stage, 120*time.Millisecond)
		defer stop()
		check(preview, 120*time.Millisecond)

		short, done := context.WithTimeout(parent, 100*time.Millisecond)
		defer done()
		optional, release := context.WithTimeout(short, 120*time.Millisecond)
		defer release()
		check(optional, 50*time.Millisecond)
		unreserved, closeStage := WithReserve(short, 0)
		defer closeStage()
		check(unreserved, 50*time.Millisecond)
	})
}

func TestClientExpiredStageBeforeDispatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := logtest.NewCollector(t)
		call := callBudget("invitations", time.Second, true)
		check := func(ctx context.Context, want codes.Code, outcome string) {
			t.Helper()
			logs.Reset()
			err := call(ctx, "/invitations.v1.InvitationsService/CreateInvitation", nil, nil, nil,
				func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
					t.Fatal("sent a request after stage cancellation")
					return nil
				})
			var event struct{ Outcome string }
			if status.Code(err) != want || json.Unmarshal(logs.Bytes(), &event) != nil || event.Outcome != outcome {
				t.Fatalf("want %s/%s, got %v and %s", want, outcome, err, logs.String())
			}
		}

		caller, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		stage, finish := WithReserve(caller, CallerReserve)
		defer finish()
		preview, stop := context.WithTimeout(stage, 10*time.Millisecond)
		defer stop()
		<-preview.Done()
		check(preview, codes.DeadlineExceeded, "timeout")
		<-stage.Done()
		check(stage, codes.DeadlineExceeded, "budget_exhausted")
		<-caller.Done()
		check(stage, codes.DeadlineExceeded, "timeout")

		short, closeCaller := context.WithTimeout(t.Context(), CallerReserve)
		exhausted, closeStage := WithReserve(short, CallerReserve)
		defer closeStage()
		check(exhausted, codes.DeadlineExceeded, "budget_exhausted")
		closeCaller()
		canceled, release := WithReserve(short, CallerReserve)
		defer release()
		check(canceled, codes.Canceled, "canceled")
	})
}

func TestClientHealthLimitsAndCancellation(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	observed := make(chan error, 1)
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if check, ok := req.(*healthpb.HealthCheckRequest); ok && check.GetService() == "block" {
			cancel()
			<-ctx.Done()
			observed <- ctx.Err()
			return nil, ctx.Err()
		}
		return next(ctx, req)
	}))
	probe := health.NewServer()
	healthpb.RegisterHealthServer(server, probe)
	stopped := make(chan error, 1)
	go func() { stopped <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})

	caller := Caller{ListenOn: "127.0.0.1:8080", MaxBytes: 256, TimeoutMillis: 1500}
	conn, err := ConnectLocal("peer", caller, Target{Target: listener.Addr().String(), TimeoutMillis: 1000})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if Ready(t.Context(), nil) {
		t.Fatal("missing connection reported ready")
	}
	if !Ready(t.Context(), conn) {
		t.Fatal("serving peer reported unavailable")
	}
	probe.Shutdown()
	if Ready(t.Context(), conn) {
		t.Fatal("non-serving peer reported ready")
	}
	probe.Resume()

	client := healthpb.NewHealthClient(conn)
	req := &healthpb.HealthCheckRequest{Service: strings.Repeat("x", 253)}
	if proto.Size(req) != int(caller.MaxBytes) {
		t.Fatal("expected a request at the exact wire limit")
	}
	probe.SetServingStatus(req.GetService(), healthpb.HealthCheckResponse_SERVING)
	if _, err := client.Check(t.Context(), req); err != nil {
		t.Fatalf("at limit: %v", err)
	}
	req.Service += "x"
	if _, err := client.Check(t.Context(), req); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversized request: %v", err)
	}
	if _, err := client.List(t.Context(), &healthpb.HealthListRequest{}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversized response: %v", err)
	}
	if _, err := client.Check(t.Context(), &healthpb.HealthCheckRequest{Service: "unknown"}); status.Code(err) != codes.NotFound || strings.Contains(err.Error(), "unknown service") {
		t.Fatalf("expected redacted status, got %v", err)
	}
	if _, err := client.Check(ctx, &healthpb.HealthCheckRequest{Service: "block"}); status.Code(err) != codes.Canceled {
		t.Fatalf("canceled request: %v", err)
	}
	select {
	case err := <-observed:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("server observed %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation did not reach the server")
	}
}

func writeClientPKI(t *testing.T, now time.Time) string {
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
	for i, name := range []string{"ca", "server", "quotes.test"} {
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
			cert.DNSNames, cert.ExtKeyUsage = []string{name}, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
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

func TestClientValidationRejectsAddressMismatchAndInvalidInputs(t *testing.T) {
	dir := writeClientPKI(t, time.Now())
	files := rpctls.TLS{
		CAFile:   filepath.Join(dir, "ca.pem"),
		CertFile: filepath.Join(dir, "quotes.test.pem"),
		KeyFile:  filepath.Join(dir, "quotes.test.key"),
	}
	validLocal := Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 4096}
	validTarget := Target{Target: "127.0.0.1:8081", TimeoutMillis: 400}

	for _, tc := range []struct {
		name   string
		peer   string
		caller Caller
		target Target
	}{
		{"bad_peer_name", "Bad Name", validLocal, validTarget},
		{"self_dial", "rates", validLocal, Target{Target: validLocal.ListenOn, TimeoutMillis: 400}},
		{"non_loopback_caller", "rates", Caller{ListenOn: "0.0.0.0:8080", TimeoutMillis: 1000, MaxBytes: 4096}, validTarget},
		{"non_loopback_target", "rates", validLocal, Target{Target: "rates.test:8081", TimeoutMillis: 400}},
		{"local_timeout_too_high", "rates", Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 2001, MaxBytes: 4096}, validTarget},
		{"missing_reserve", "rates", validLocal, Target{Target: validTarget.Target, TimeoutMillis: 960}},
		{"short_peer_timeout", "rates", validLocal, Target{Target: validTarget.Target, TimeoutMillis: 24}},
		{"small_max_bytes", "rates", Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 255}, validTarget},
	} {
		t.Run("local/"+tc.name, func(t *testing.T) {
			if conn, err := ConnectLocal(tc.peer, tc.caller, tc.target); err == nil || conn != nil {
				if conn != nil {
					_ = conn.Close()
				}
				t.Fatalf("ConnectLocal accepted invalid %s", tc.name)
			}
		})
	}

	validTLS := Caller{ListenOn: "[::]:8443", TimeoutMillis: 1000, MaxBytes: 4096}
	for _, tc := range []struct {
		name       string
		caller     Caller
		target     Target
		serverName string
	}{
		{"unspecified_self_v4", validTLS, Target{Target: "127.0.0.1:8443", TimeoutMillis: 400}, "server.test"},
		{"unspecified_self_v6", validTLS, Target{Target: "[::1]:8443", TimeoutMillis: 400}, "server.test"},
		{"unspecified_self_localhost", validTLS, Target{Target: "localhost:8443", TimeoutMillis: 400}, "server.test"},
		{"loopback_self_localhost", Caller{ListenOn: "127.0.0.1:8443", TimeoutMillis: 1000, MaxBytes: 4096}, Target{Target: "localhost:8443", TimeoutMillis: 400}, "server.test"},
		{"timeout_overflow", Caller{ListenOn: "127.0.0.1:8443", TimeoutMillis: math.MaxInt64, MaxBytes: 4096}, Target{Target: "rates.test:8444", TimeoutMillis: 400}, "server.test"},
		{"wildcard_server", validTLS, Target{Target: "rates.test:8444", TimeoutMillis: 400}, "*.test"},
		{"missing_reserve", validTLS, Target{Target: "rates.test:8444", TimeoutMillis: 1000}, "server.test"},
	} {
		t.Run("tls/"+tc.name, func(t *testing.T) {
			if conn, err := ConnectTLS("rates", tc.caller, tc.target, files, tc.serverName); err == nil || conn != nil {
				if conn != nil {
					_ = conn.Close()
				}
				t.Fatalf("ConnectTLS accepted invalid %s", tc.name)
			}
		})
	}

	for _, tc := range []struct {
		name       string
		peerName   string
		maxBytes   int64
		target     Target
		serverName string
	}{
		{"badName", "Bad", 4096, Target{Target: "rates.test:8444", TimeoutMillis: 500}, "server.test"},
		{"smallBytes", "invitations", 128, Target{Target: "rates.test:8444", TimeoutMillis: 500}, "server.test"},
		{"largeBytes", "invitations", 2 << 20, Target{Target: "rates.test:8444", TimeoutMillis: 500}, "server.test"},
		{"badTarget", "invitations", 4096, Target{Target: "not-an-endpoint", TimeoutMillis: 500}, "server.test"},
		{"shortTimeout", "invitations", 4096, Target{Target: "rates.test:8444", TimeoutMillis: 99}, "server.test"},
		{"longTimeout", "invitations", 4096, Target{Target: "rates.test:8444", TimeoutMillis: 10001}, "server.test"},
		{"wildcardServer", "invitations", 4096, Target{Target: "rates.test:8444", TimeoutMillis: 500}, "*.test"},
	} {
		t.Run("worker/"+tc.name, func(t *testing.T) {
			if conn, err := ConnectWorkerTLS(tc.peerName, tc.maxBytes, tc.target, files, tc.serverName); err == nil || conn != nil {
				if conn != nil {
					_ = conn.Close()
				}
				t.Fatalf("ConnectWorkerTLS accepted invalid %s", tc.name)
			}
		})
	}
}

func TestClientDialTargetsIPv4IPv6AndDNS(t *testing.T) {
	dir := writeClientPKI(t, time.Now())
	clientFiles := rpctls.TLS{
		CAFile:   filepath.Join(dir, "ca.pem"),
		CertFile: filepath.Join(dir, "quotes.test.pem"),
		KeyFile:  filepath.Join(dir, "quotes.test.key"),
	}
	serverFiles := rpctls.TLS{
		CAFile:   filepath.Join(dir, "ca.pem"),
		CertFile: filepath.Join(dir, "server.pem"),
		KeyFile:  filepath.Join(dir, "server.key"),
	}

	dnsConn, err := ConnectWorkerTLS("rates", 4096, Target{Target: "rates.internal:8443", TimeoutMillis: 500}, clientFiles, "server.test")
	if err != nil {
		t.Fatal(err)
	}
	defer dnsConn.Close()
	if got := dnsConn.CanonicalTarget(); got != "dns:///rates.internal:8443" {
		t.Fatalf("DNS target = %q, want dns:///rates.internal:8443", got)
	}

	v6Listener, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Fatal(err)
	}
	serverCreds, err := serverFiles.Credentials([]string{"quotes.test"}, x509.ExtKeyUsageServerAuth)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.Creds(serverCreds))
	healthpb.RegisterHealthServer(srv, health.NewServer())
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Serve(v6Listener) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})

	v6Target := v6Listener.Addr().String()
	v6Conn, err := ConnectTLS("rates",
		Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 4096},
		Target{Target: v6Target, TimeoutMillis: 1000},
		clientFiles, "server.test",
	)
	if err != nil {
		t.Fatal(err)
	}
	defer v6Conn.Close()
	if got := v6Conn.CanonicalTarget(); got != "passthrough:///"+v6Target {
		t.Fatalf("IPv6 target = %q, want passthrough:///%s", got, v6Target)
	}
	if !Ready(t.Context(), v6Conn) {
		t.Fatal("IPv6 mTLS health check failed")
	}
}

func TestClientIgnoresProxyAndDisablesUnauthorizedRetries(t *testing.T) {
	proxyListener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var proxyHits atomic.Int32
	proxyDone := make(chan struct{})
	go func() {
		defer close(proxyDone)
		for {
			c, acceptErr := proxyListener.Accept()
			if acceptErr != nil {
				return
			}
			proxyHits.Add(1)
			_ = c.Close()
		}
	}()
	t.Cleanup(func() {
		_ = proxyListener.Close()
		<-proxyDone
	})

	proxyURL := "http://" + proxyListener.Addr().String()
	t.Setenv("HTTP_PROXY", proxyURL)
	t.Setenv("HTTPS_PROXY", proxyURL)
	t.Setenv("http_proxy", proxyURL)
	t.Setenv("https_proxy", proxyURL)
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var attempts atomic.Int32
	var mode atomic.Int32
	var srv *grpc.Server
	srv = grpc.NewServer(grpc.UnaryInterceptor(func(_ context.Context, _ any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		attempts.Add(1)
		if mode.Load() == 1 {
			go srv.Stop()
			return nil, status.Error(codes.Unavailable, "dropped after entry")
		}
		return nil, status.Error(codes.Unavailable, "retry forbidden")
	}))
	healthpb.RegisterHealthServer(srv, health.NewServer())
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Serve(listener) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-stopped; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})

	conn, err := ConnectLocal("rates",
		Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 4096},
		Target{Target: listener.Addr().String(), TimeoutMillis: 1000},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	_, err = healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("unavailable call = %v, want Unavailable", err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("server saw %d attempts on Unavailable, want 1", got)
	}
	if got := proxyHits.Load(); got != 0 {
		t.Fatalf("client contacted proxy %d times", got)
	}

	mode.Store(1)
	_, err = healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("drop-after-entry call = %v, want Unavailable", err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("server saw %d total attempts after drop-on-entry, want 2", got)
	}
	if got := proxyHits.Load(); got != 0 {
		t.Fatalf("client contacted proxy %d times", got)
	}
}

func TestClientIgnoresProxyWithNonLoopbackSubprocess(t *testing.T) {
	if phase := os.Getenv("TEST_RPCCLIENT_NO_PROXY"); phase != "" {
		dir := os.Getenv("TEST_RPCCLIENT_TLS_DIR")
		files := rpctls.TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, "quotes.test.pem"),
			KeyFile:  filepath.Join(dir, "quotes.test.key"),
		}
		if phase == "client" {
			conn, err := ConnectWorkerTLS("rates", 4096, Target{Target: "192.0.2.1:8443", TimeoutMillis: 150}, files, "server.test")
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
			defer cancel()
			_, _ = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
			return
		}
		conn, err := grpc.NewClient("passthrough:///192.0.2.1:8443", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		_, _ = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
		return
	}

	dir := writeClientPKI(t, time.Now())
	proxyListener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var proxyHits atomic.Int32
	proxyDone := make(chan struct{})
	go func() {
		defer close(proxyDone)
		for {
			c, acceptErr := proxyListener.Accept()
			if acceptErr != nil {
				return
			}
			proxyHits.Add(1)
			_ = c.Close()
		}
	}()
	t.Cleanup(func() {
		_ = proxyListener.Close()
		<-proxyDone
	})

	runPhase := func(phase string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestClientIgnoresProxyWithNonLoopbackSubprocess$")
		proxyURL := "http://" + proxyListener.Addr().String()
		cmd.Env = append(os.Environ(),
			"TEST_RPCCLIENT_NO_PROXY="+phase,
			"TEST_RPCCLIENT_TLS_DIR="+dir,
			"HTTP_PROXY="+proxyURL,
			"HTTPS_PROXY="+proxyURL,
			"http_proxy="+proxyURL,
			"https_proxy="+proxyURL,
			"NO_PROXY=",
			"no_proxy=",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("phase %s failed: %v\n%s", phase, err, out)
		}
	}

	runPhase("client")
	if got := proxyHits.Load(); got != 0 {
		t.Fatalf("rpcclient contacted proxy %d times, want 0", got)
	}
	runPhase("control")
	if got := proxyHits.Load(); got == 0 {
		t.Fatal("control grpc.NewClient without WithNoProxy did not contact proxy")
	}
}

func TestClientDisablesDNSServiceConfigAndRetries(t *testing.T) {
	const host = "retry.test"
	const retryTXT = `grpc_config=[{"serviceConfig":{"methodConfig":[{"name":[{}],"retryPolicy":{"maxAttempts":4,"initialBackoff":"0.01s","maxBackoff":"0.02s","backoffMultiplier":1.5,"retryableStatusCodes":["UNAVAILABLE"]}}]}}]`

	socket, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	oldResolver := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, socket.LocalAddr().String())
		},
	}
	dnsDone := make(chan struct{})
	go func() {
		defer close(dnsDone)
		var buf [1500]byte
		for {
			n, caller, readErr := socket.ReadFrom(buf[:])
			if readErr != nil {
				return
			}
			var msg dnsmessage.Message
			if err := msg.Unpack(buf[:n]); err != nil || len(msg.Questions) != 1 {
				continue
			}
			q := msg.Questions[0]
			msg.Response, msg.Authoritative, msg.Additionals = true, true, nil
			a := dnsmessage.Resource{Header: dnsmessage.ResourceHeader{Name: q.Name, Class: q.Class, TTL: 1}}
			switch {
			case q.Name.String() == host+"." && q.Type == dnsmessage.TypeA:
				a.Body = &dnsmessage.AResource{A: [4]byte{127, 0, 0, 1}}
			case q.Name.String() == "_grpc_config."+host+"." && q.Type == dnsmessage.TypeTXT:
				a.Body = &dnsmessage.TXTResource{TXT: []string{retryTXT}}
			default:
				msg.RCode = dnsmessage.RCodeNameError
			}
			if a.Body != nil {
				msg.Answers = []dnsmessage.Resource{a}
			}
			if reply, packErr := msg.Pack(); packErr == nil {
				_, _ = socket.WriteTo(reply, caller)
			}
		}
	}()
	t.Cleanup(func() {
		net.DefaultResolver = oldResolver
		_ = socket.Close()
		<-dnsDone
	})

	dir := writeClientPKI(t, time.Now())
	srvCreds, err := (rpctls.TLS{
		CAFile:   filepath.Join(dir, "ca.pem"),
		CertFile: filepath.Join(dir, "server.pem"),
		KeyFile:  filepath.Join(dir, "server.key"),
	}).Credentials([]string{"quotes.test"}, x509.ExtKeyUsageServerAuth)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var attempts atomic.Int32
	srv := grpc.NewServer(
		grpc.Creds(srvCreds),
		grpc.UnaryInterceptor(func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) {
			attempts.Add(1)
			return nil, status.Error(codes.Unavailable, "forced unavailable")
		}),
	)
	healthpb.RegisterHealthServer(srv, health.NewServer())
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-stopped; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})

	_, port, err := net.SplitHostPort(lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	clientFiles := rpctls.TLS{
		CAFile:   filepath.Join(dir, "ca.pem"),
		CertFile: filepath.Join(dir, "quotes.test.pem"),
		KeyFile:  filepath.Join(dir, "quotes.test.key"),
	}
	clientCreds, err := clientFiles.Credentials([]string{"server.test"}, x509.ExtKeyUsageClientAuth)
	if err != nil {
		t.Fatal(err)
	}

	control, err := grpc.NewClient("dns:///"+host+":"+port,
		grpc.WithTransportCredentials(clientCreds),
		grpc.WithAuthority("server.test"),
		grpc.WithNoProxy(),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	if _, err := healthpb.NewHealthClient(control).Check(t.Context(), &healthpb.HealthCheckRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("control call = %v, want Unavailable", err)
	}
	if got := attempts.Load(); got != 4 {
		t.Fatalf("control without WithDisableServiceConfig/WithDisableRetry saw %d attempts, want 4", got)
	}

	attempts.Store(0)
	conn, err := ConnectWorkerTLS("rates", 4096, Target{Target: host + ":" + port, TimeoutMillis: 1000}, clientFiles, "server.test")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("rpcclient call = %v, want Unavailable", err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("rpcclient saw %d attempts with DNS retryPolicy, want 1", got)
	}
}

func TestClientRejectsOversizedServerHeaders(t *testing.T) {
	lis, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		_ = grpc.SetHeader(ctx, metadata.Pairs("x-pad", strings.Repeat("a", 10<<10)))
		return handle(ctx, req)
	}))
	healthpb.RegisterHealthServer(srv, health.NewServer())
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-stopped; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})

	conn, err := ConnectLocal("rates",
		Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1500, MaxBytes: 4096},
		Target{Target: lis.Addr().String(), TimeoutMillis: 1000},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if _, err := healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{}); err == nil {
		t.Fatal("client accepted >8 KiB response headers")
	}
}

func TestClientTraceparentMetadataIsolationAndSingleSpanEnd(t *testing.T) {
	const (
		firstTrace  = "4bf92f3577b34da6a3ce929d0e0e4736"
		secondTrace = "11111111111111111111111111111111"
		spanHex     = "0123456789abcdef"
	)

	t.Run("injectPreservesOutgoingMetadataKeepsSourceImmutableAndOnlySetsTraceparent", func(t *testing.T) {
		tid, err := trace.TraceIDFromHex(firstTrace)
		if err != nil {
			t.Fatal(err)
		}
		sid, err := trace.SpanIDFromHex(spanHex)
		if err != nil {
			t.Fatal(err)
		}
		ts, err := trace.ParseTraceState("vendor=secret")
		if err != nil {
			t.Fatal(err)
		}
		bag, err := baggage.Parse("k=secret")
		if err != nil {
			t.Fatal(err)
		}
		sc := trace.NewSpanContext(trace.SpanContextConfig{
			TraceID:    tid,
			SpanID:     sid,
			TraceFlags: trace.FlagsSampled,
			TraceState: ts,
		})
		origMD := metadata.Pairs(
			"authorization", "Bearer keep-token",
			"x-custom", "keep-value",
			"traceparent", "00-"+secondTrace+"-00f067aa0ba902b8-01",
		)
		srcCtx := metadata.NewOutgoingContext(t.Context(), origMD)
		srcCtx = metadata.AppendToOutgoingContext(srcCtx, "x-appended", "keep-appended")
		srcCtx = trace.ContextWithSpanContext(srcCtx, sc)
		srcCtx = baggage.ContextWithBaggage(srcCtx, bag)

		outCtx := injectTraceContext(srcCtx)
		outMD, ok := metadata.FromOutgoingContext(outCtx)
		if !ok {
			t.Fatal("missing outgoing metadata after inject")
		}
		wantTP := "00-" + firstTrace + "-" + spanHex + "-01"
		if vals := outMD.Get("traceparent"); len(vals) != 1 || vals[0] != wantTP {
			t.Fatalf("outgoing traceparent = %v, want [%s]", vals, wantTP)
		}
		if vals := outMD.Get("authorization"); len(vals) != 1 || vals[0] != "Bearer keep-token" {
			t.Fatalf("lost authorization metadata: %v", vals)
		}
		if vals := outMD.Get("x-custom"); len(vals) != 1 || vals[0] != "keep-value" {
			t.Fatalf("lost x-custom metadata: %v", vals)
		}
		if vals := outMD.Get("x-appended"); len(vals) != 1 || vals[0] != "keep-appended" {
			t.Fatalf("lost x-appended metadata: %v", vals)
		}
		if len(outMD.Get("tracestate")) != 0 || len(outMD.Get("baggage")) != 0 {
			t.Fatalf("injected forbidden propagation headers: %v", outMD)
		}

		srcMD, ok := metadata.FromOutgoingContext(srcCtx)
		if !ok {
			t.Fatal("source context lost outgoing metadata")
		}
		if vals := srcMD.Get("traceparent"); len(vals) != 1 || vals[0] != "00-"+secondTrace+"-00f067aa0ba902b8-01" {
			t.Fatalf("source context traceparent mutated: %v", vals)
		}
		if vals := origMD.Get("traceparent"); len(vals) != 1 || vals[0] != "00-"+secondTrace+"-00f067aa0ba902b8-01" {
			t.Fatalf("original metadata map mutated: %v", vals)
		}
	})

	t.Run("injectWithoutValidSpanLeavesContextUnchanged", func(t *testing.T) {
		noSpan := t.Context()
		if got := injectTraceContext(noSpan); got != noSpan {
			t.Fatal("changed context without valid span or metadata")
		}
		withMD := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("x-keep", "1"))
		got := injectTraceContext(withMD)
		if got != withMD {
			t.Fatal("changed context with outgoing metadata and no valid span")
		}
		md, _ := metadata.FromOutgoingContext(got)
		if len(md.Get("traceparent")) != 0 || len(md.Get("x-keep")) != 1 || md.Get("x-keep")[0] != "1" {
			t.Fatalf("unexpected outgoing metadata without valid span: %v", md)
		}
	})

	t.Run("singleSpanEndOnSuccessErrorAndPanic", func(t *testing.T) {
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
		logtest.Discard(t)

		call := callBudget("catalog", 500*time.Millisecond, true)
		method := "/catalog.v1.CatalogService/GetOffer"

		outCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("x-keep", "1"))
		var seenTP string
		var seenKeep []string
		if err := call(outCtx, method, nil, nil, nil, func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
			md, _ := metadata.FromOutgoingContext(ctx)
			if vals := md.Get("traceparent"); len(vals) == 1 {
				seenTP = vals[0]
			}
			seenKeep = md.Get("x-keep")
			return nil
		}); err != nil {
			t.Fatalf("ok call: %v", err)
		}
		if seenTP == "" || len(seenKeep) != 1 || seenKeep[0] != "1" {
			t.Fatalf("unexpected outgoing metadata on ok call: tp=%q keep=%v", seenTP, seenKeep)
		}

		err := call(t.Context(), method, nil, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			return status.Error(codes.Unavailable, "private downstream details")
		})
		if status.Code(err) != codes.Unavailable || strings.Contains(err.Error(), "private") {
			t.Fatalf("error call = %v, want sanitized Unavailable", err)
		}

		panicked := false
		func() {
			defer func() {
				if recover() != nil {
					panicked = true
				}
			}()
			_ = call(t.Context(), method, nil, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
				panic("boom")
			})
		}()
		if !panicked {
			t.Fatal("expected panic to propagate")
		}

		spans := recorder.Ended()
		if len(spans) != 3 {
			t.Fatalf("ended spans = %d, want 3 (exactly one end per call)", len(spans))
		}
		if spans[0].Status().Code != otelcodes.Unset {
			t.Errorf("ok span status = %+v, want Unset", spans[0].Status())
		}
		if spans[1].Status().Code != otelcodes.Error || spans[1].Status().Description != codes.Unavailable.String() {
			t.Errorf("error span status = %+v, want Error/Unavailable", spans[1].Status())
		}

		var rm metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &rm); err != nil {
			t.Fatal(err)
		}
		var totalCalls int64
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.Name != "rpc_client_calls_total" {
					continue
				}
				if sum, ok := m.Data.(metricdata.Sum[int64]); ok {
					for _, dp := range sum.DataPoints {
						totalCalls += dp.Value
					}
				}
			}
		}
		if totalCalls != 2 {
			t.Fatalf("rpc_client_calls_total = %d, want 2", totalCalls)
		}
	})
}
