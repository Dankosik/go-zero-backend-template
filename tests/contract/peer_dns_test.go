package contract_test

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/zeromicro/go-zero/rest"
	"golang.org/x/net/dns/dnsmessage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	grpcpeer "google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/mtls"
)

const ratesRoute = "rates.route.test"

func routeDNS(t *testing.T) *atomic.Bool {
	t.Helper()
	socket, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	old := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, socket.LocalAddr().String())
	}}
	var ipv6 atomic.Bool
	var wg sync.WaitGroup
	wg.Go(func() {
		var buf [1500]byte
		for {
			n, caller, err := socket.ReadFrom(buf[:])
			if err != nil {
				if !errors.Is(err, net.ErrClosed) {
					t.Error(err)
				}
				return
			}
			var msg dnsmessage.Message
			if err := msg.Unpack(buf[:n]); err != nil || len(msg.Questions) != 1 {
				t.Error("expected a single DNS question")
				return
			}
			q := msg.Questions[0]
			msg.Response, msg.Authoritative, msg.Additionals = true, true, nil
			a := dnsmessage.Resource{Header: dnsmessage.ResourceHeader{Name: q.Name, Class: q.Class, TTL: 1}}
			switch {
			case q.Name.String() != ratesRoute+".":
				msg.RCode = dnsmessage.RCodeNameError
			case !ipv6.Load() && q.Type == dnsmessage.TypeA:
				a.Body = &dnsmessage.AResource{A: [4]byte{127, 0, 0, 1}}
			case ipv6.Load() && q.Type == dnsmessage.TypeAAAA:
				a.Body = &dnsmessage.AAAAResource{AAAA: [16]byte{15: 1}}
			}
			if a.Body != nil {
				msg.Answers = []dnsmessage.Resource{a}
			}
			reply, err := msg.Pack()
			if err != nil {
				t.Error(err)
				return
			}
			if _, err := socket.WriteTo(reply, caller); err != nil && !errors.Is(err, net.ErrClosed) {
				t.Error(err)
				return
			}
		}
	})
	t.Cleanup(func() {
		net.DefaultResolver = old
		socket.Close()
		wg.Wait()
	})
	return &ipv6
}

func routeResponder(t *testing.T, listener net.Listener, dir string) (*grpc.Server, *countedRates) {
	t.Helper()
	files := peerFiles(dir, "server")
	pair, err := tls.LoadX509KeyPair(files.CertFile, files.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: testClientTLS(t, peerFiles(dir, "quotes.test")).RootCAs,
	}
	check := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		caller, _ := grpcpeer.FromContext(ctx)
		info, ok := caller.AuthInfo.(credentials.TLSInfo)
		if !ok || info.State.ServerName != "server.test" || !slices.Equal(md.Get(":authority"), []string{"server.test"}) {
			t.Error("service identity was replaced by the routing address")
		}
		for _, values := range md {
			if strings.Contains(strings.Join(values, " "), marker) {
				t.Error("private input reached RPC metadata")
			}
		}
		return next(ctx, req)
	}
	s := grpc.NewServer(grpc.Creds(credentials.NewTLS(cfg)), grpc.UnaryInterceptor(check))
	rates := new(countedRates)
	ratesv1.RegisterRatesServiceServer(s, rates)
	go s.Serve(listener)
	t.Cleanup(s.Stop)
	return s, rates
}

func TestPeerRestart(t *testing.T) {
	if target := os.Getenv("TEST_RATES_TARGET"); target != "" {
		callRates(t, target, os.Getenv("TEST_RATES_DIR"))
		return
	}
	t.Parallel()
	dir, next := t.TempDir(), t.TempDir()
	var overlap []byte
	for _, mount := range []string{dir, next} {
		if err := mtls.Write(mount, "quotes.test"); err != nil {
			t.Fatal(err)
		}
		ca, err := os.ReadFile(peerFiles(mount, "server").CAFile)
		if err != nil {
			t.Fatal(err)
		}
		overlap = append(overlap, ca...)
	}
	for _, mount := range []string{dir, next} {
		if err := os.WriteFile(peerFiles(mount, "server").CAFile, overlap, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	old, replacement := listen(t), listen(t)
	_, before := routeResponder(t, old, dir)
	_, after := routeResponder(t, replacement, next)
	for _, step := range []struct {
		listener      net.Listener
		first, second int32
	}{
		{old, 1, 0},
		{replacement, 1, 1},
		{old, 2, 1},
	} {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPeerRestart$")
		cmd.Env = append(os.Environ(), "TEST_RATES_DIR="+dir, "TEST_RATES_TARGET="+step.listener.Addr().String())
		logs, err := cmd.CombinedOutput()
		cancel()
		if strings.Contains(string(logs), marker) {
			t.Fatal("HTTP credentials in caller logs")
		}
		if err != nil {
			t.Fatalf("caller failed: %v\n%s", err, logs)
		}
		if !strings.Contains(string(logs), "http request") {
			t.Fatal("missing HTTP completion log")
		}
		if a, b := before.calls.Load(), after.calls.Load(); a != step.first || b != step.second {
			t.Fatalf("expected calls (%d, %d), got (%d, %d)", step.first, step.second, a, b)
		}
	}
}

func callRates(t *testing.T, target, dir string) {
	t.Helper()
	c := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxConcurrent: 2, MaxBytes: 4096}
	conn, err := rpcclient.ConnectTLS("rates",
		rpcclient.Caller{ListenOn: c.ListenOn, TimeoutMillis: c.TimeoutMillis, MaxBytes: c.MaxBytes},
		rpcclient.Target{Target: target, TimeoutMillis: 1000},
		peerFiles(dir, "quotes.test"), "server.test",
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	s, err := web.New("caller", c, nil)
	if err != nil {
		t.Fatal(err)
	}
	client := ratesv1.NewRatesServiceClient(conn)
	s.Routes.AddRoute(rest.Route{Method: "GET", Path: "/rate", Handler: func(w http.ResponseWriter, r *http.Request) {
		for _, name := range []string{"Authorization", "Cookie", "Idempotency-Key"} {
			if !strings.Contains(r.Header.Get(name), marker) {
				t.Errorf("missing %s test input", name)
			}
		}
		rate, err := client.GetRate(r.Context(), &ratesv1.GetRateRequest{Tier: new("priority")})
		if err != nil || rate.GetRateBps() != 250 {
			t.Errorf("missing rate: %v, %v", rate, err)
		}
		w.WriteHeader(http.StatusNoContent)
	}})
	routes, err := rest.NewServerless(s.Routes)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	routes.Serve(w, request(t, c.ListenOn, "GET", "/rate", ""))
	if w.Code != http.StatusNoContent {
		t.Fatalf("lookup returned HTTP %d", w.Code)
	}
}

func TestPeerAddressChange(t *testing.T) {
	if os.Getenv("TEST_ISOLATED_RESOLVER") == "" {
		t.Parallel()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.v", "-test.run=^"+t.Name()+"$")
		cmd.Env = append(os.Environ(), "TEST_ISOLATED_RESOLVER=1")
		output, err := cmd.CombinedOutput()
		if err != nil || !strings.Contains(string(output), "--- PASS: "+t.Name()+" (") {
			t.Fatalf("isolated resolver: %v\n%s", err, output)
		}
		return
	}
	dir := t.TempDir()
	if err := mtls.Write(dir, "quotes.test"); err != nil {
		t.Fatal(err)
	}
	old := listen(t)
	_, port, err := net.SplitHostPort(old.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := net.Listen("tcp6", net.JoinHostPort("::1", port))
	if err != nil {
		t.Fatal(err)
	}
	server, before := routeResponder(t, old, dir)
	_, after := routeResponder(t, replacement, dir)
	ipv6 := routeDNS(t)
	caller := rpcclient.Caller{ListenOn: address(t), TimeoutMillis: 2000, MaxBytes: 4096}
	p := rpcclient.Target{Target: net.JoinHostPort(ratesRoute, port), TimeoutMillis: 1000}
	conn, err := rpcclient.ConnectTLS("rates", caller, p, peerFiles(dir, "quotes.test"), "server.test")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if conn.CanonicalTarget() != "dns:///"+p.Target {
		t.Fatalf("unexpected resolver target %q", conn.CanonicalTarget())
	}
	client := ratesv1.NewRatesServiceClient(conn)
	req := &ratesv1.GetRateRequest{Tier: new("priority")}
	reply, err := client.GetRate(t.Context(), req)
	if err != nil || reply.GetRateBps() != 250 || before.calls.Load() != 1 || after.calls.Load() != 0 {
		t.Fatalf("missing first responder: %v, %v", reply, err)
	}
	start := time.Now()
	ipv6.Store(true)
	server.Stop()
	retryCtx, cancelRetry := context.WithTimeout(t.Context(), time.Minute)
	defer cancelRetry()
	failures := 0
	reply, err = backoff.Retry(retryCtx, func() (*ratesv1.GetRateResponse, error) {
		reply, err := client.GetRate(retryCtx, req)
		if err == nil {
			return reply, nil
		}
		failures++
		if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "Unavailable" {
			return nil, backoff.Permanent(err)
		}
		return nil, err
	}, backoff.WithBackOff(backoff.NewConstantBackOff(250*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("failed to recover after %d lookups: %v", failures, err)
	}
	if reply.GetRateBps() != 250 || before.calls.Load() != 1 || after.calls.Load() != 1 {
		t.Fatal("expected exactly one lookup per responder")
	}
	t.Logf("DNS change, old server retired, %d failed lookups, recovery in %v", failures, time.Since(start))
}
