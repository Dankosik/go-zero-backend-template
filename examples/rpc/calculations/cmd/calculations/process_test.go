package main_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/rpc/gen/catalogv1"
	"example.com/backend/examples/rpc/gen/ratesv1"
)

const (
	product  = "00000000-0000-4000-8000-000000000001"
	request  = `{"tier":"priority","product_id":"` + product + `"}`
	complete = `{"amount_minor":12345,"rate_bps":250,"fee_minor":308}`
	partial  = `{"rate_bps":250,"missing":"catalog"}`
)

type control struct {
	healthpb.UnimplementedHealthServer
	calls, checks atomic.Int32
	next          atomic.Pointer[hold]
}

func (c *control) Check(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	c.checks.Add(1)
	return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
}

type hold struct {
	entered chan context.Context
	release chan error
}

func (c *control) hold() *hold {
	h := &hold{make(chan context.Context, 1), make(chan error, 1)}
	c.next.Store(h)
	return h
}

func (c *control) begin(ctx context.Context) error {
	c.calls.Add(1)
	if h := c.next.Swap(nil); h != nil {
		h.entered <- ctx
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-h.release:
			return err
		}
	}
	return nil
}

type rates struct {
	ratesv1.UnimplementedRatesServiceServer
	control
	reply atomic.Pointer[ratesv1.GetRateResponse]
}

func (s *rates) GetRate(ctx context.Context, req *ratesv1.GetRateRequest) (*ratesv1.GetRateResponse, error) {
	var rate int64
	switch req.GetTier() {
	case "priority":
		rate = 250
	case "standard":
		rate = 100
	default:
		return nil, fmt.Errorf("unexpected tier %q", req.GetTier())
	}
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	if reply := s.reply.Load(); reply != nil {
		return reply, nil
	}
	return &ratesv1.GetRateResponse{Tier: new(req.GetTier()), RateBps: new(rate)}, nil
}

type catalog struct {
	catalogv1.UnimplementedCatalogServiceServer
	control
	reply atomic.Pointer[catalogv1.GetOfferResponse]
}

func (s *catalog) GetOffer(ctx context.Context, req *catalogv1.GetOfferRequest) (*catalogv1.GetOfferResponse, error) {
	if req.GetProductId() != product {
		return nil, fmt.Errorf("unexpected product %q", req.GetProductId())
	}
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	if reply := s.reply.Load(); reply != nil {
		return reply, nil
	}
	return &catalogv1.GetOfferResponse{ProductId: product, AmountMinor: new(int64(12345)), Currency: "USD", OfferRevision: new(int64(7))}, nil
}

func serve(t *testing.T, addr string, register func(*grpc.Server)) *grpc.Server {
	t.Helper()
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	register(g)
	stopped := make(chan error, 1)
	go func() { stopped <- g.Serve(l) }()
	t.Cleanup(func() {
		g.Stop()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})
	return g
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

func start(t *testing.T, addr, ratesAddr, catalogAddr string) (*exec.Cmd, *bytes.Buffer) {
	t.Helper()
	dir := t.TempDir()
	binary, file := filepath.Join(dir, "calculations"), filepath.Join(dir, "settings.yaml")
	build := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", binary, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	data := fmt.Sprintf(`Profile: local
ListenOn: %s
TimeoutMillis: 2000
MaxBytes: 4096
MaxConcurrent: 2
Peers:
  Rates:
    Target: %s
    TimeoutMillis: 1850
  Catalog:
    Target: %s
    TimeoutMillis: 1850
`, addr, ratesAddr, catalogAddr)
	if err := os.WriteFile(file, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, binary, "-f", file)
	var logs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &logs, &logs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
		if t.Failed() {
			t.Log(logs.String())
		}
	})
	return cmd, &logs
}

type response struct {
	status int
	body   jsontext.Value
	media  string
	err    error
}

func send(req *http.Request) response {
	client := http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(req)
	if err != nil {
		return response{err: err}
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 65536))
	media, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type"))
	return response{res.StatusCode, body, media, err}
}

func ready(t *testing.T, base string, status int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	get := func(path string) response {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		return send(req)
	}
	pending := errors.New("service readiness did not converge")
	r, err := backoff.Retry(ctx, func() (response, error) {
		r := get("/readyz")
		if r.err == nil && r.status == status {
			return r, nil
		}
		return r, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("expected readiness %d, got %+v", status, r)
	}
	if status == 503 {
		r.check(t, status, "unavailable")
	}
	if live := get("/livez"); live.err != nil || live.status != 200 {
		t.Fatalf("liveness: %+v", live)
	}
}

func post(ctx context.Context, base, path string) response {
	return postBody(ctx, base, path, request)
}

func postBody(ctx context.Context, base, path, body string) response {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, strings.NewReader(body))
	if err != nil {
		return response{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	return send(req)
}

func (r response) check(t *testing.T, status int, want string) {
	t.Helper()
	if r.err != nil || r.status != status {
		t.Fatalf("want %d %q, got %d %s: %v", status, want, r.status, r.body, r.err)
	}
	if status == http.StatusOK {
		expected := jsontext.Value(want)
		if r.media != "application/json" || r.body.Canonicalize() != nil || expected.Canonicalize() != nil || !bytes.Equal(r.body, expected) {
			t.Fatalf("want %s, got %s %s", want, r.media, r.body)
		}
		return
	}
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
		Title  string `json:"title"`
	}
	if r.media != "application/problem+json" || json.Unmarshal(r.body, &problem, json.RejectUnknownMembers(true)) != nil ||
		problem.Status != status || problem.Code != want || problem.Title == "" {
		t.Fatalf("want problem %d %s, got %s %s", status, want, r.media, r.body)
	}
}

func TestCalculations(t *testing.T) {
	addr, ratesAddr, catalogAddr := address(t), address(t), address(t)
	base := "http://" + addr
	r, c := new(rates), new(catalog)
	startRates := func() *grpc.Server {
		return serve(t, ratesAddr, func(g *grpc.Server) {
			healthpb.RegisterHealthServer(g, &r.control)
			ratesv1.RegisterRatesServiceServer(g, r)
		})
	}
	startCatalog := func() *grpc.Server {
		return serve(t, catalogAddr, func(g *grpc.Server) {
			healthpb.RegisterHealthServer(g, &c.control)
			catalogv1.RegisterCatalogServiceServer(g, c)
		})
	}
	cmd, procLogs := start(t, addr, ratesAddr, catalogAddr)
	both := func(t *testing.T, status int, want string) {
		t.Helper()
		for _, path := range []string{"/final", "/preview"} {
			post(t.Context(), base, path).check(t, status, want)
		}
	}
	recovered := func(t *testing.T) {
		t.Helper()
		ready(t, base, 200)
		waitCtx, cancelWait := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancelWait()
		pending := errors.New("dependency unavailable")
		reply, _ := backoff.Retry(waitCtx, func() (response, error) {
			reply := post(t.Context(), base, "/final")
			if reply.status != 503 {
				return reply, nil
			}
			reply.check(t, 503, "dependency_unavailable")
			return reply, pending
		}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0))
		reply.check(t, 200, complete)
		for _, path := range []string{"/final", "/preview"} {
			beforeRate, beforeOffer := r.calls.Load(), c.calls.Load()
			post(t.Context(), base, path).check(t, 200, complete)
			if r.calls.Load() != beforeRate+1 || c.calls.Load() != beforeOffer+1 {
				t.Fatalf("%s did not query each service exactly once", path)
			}
		}
		if r.checks.Load() == 0 || c.checks.Load() != 0 {
			t.Fatalf("health checks: Rates %d Catalog %d", r.checks.Load(), c.checks.Load())
		}
	}
	ready(t, base, 503)
	postBody(t.Context(), base, "/final", "{}").check(t, 400, "invalid_request")
	postBody(t.Context(), base, "/final", `{"tier":"priority","product_id":""}`).check(t, 400, "invalid_request")
	both(t, 503, "dependency_unavailable")
	ratesServer, catalogServer := startRates(), startCatalog()
	recovered(t)
	postBody(t.Context(), base, "/final", `{"tier":"standard","product_id":"`+product+`"}`).check(t, 200, `{"amount_minor":12345,"rate_bps":100,"fee_minor":123}`)

	if !t.Run("startupAndRecovery", func(t *testing.T) {
		catalogServer.Stop()
		ready(t, base, 200)
		post(t.Context(), base, "/final").check(t, 503, "dependency_unavailable")
		post(t.Context(), base, "/preview").check(t, 200, partial)
		startCatalog()
		recovered(t)

		ratesServer.Stop()
		ready(t, base, 503)
		both(t, 503, "dependency_unavailable")
		startRates()
		recovered(t)
	}) {
		return
	}

	t.Run("invalidReplies", func(t *testing.T) {
		t.Cleanup(func() {
			r.reply.Store(nil)
			c.reply.Store(nil)
		})
		for _, rate := range []*ratesv1.GetRateResponse{
			{RateBps: new(int64(250))},
			{Tier: new("standard"), RateBps: new(int64(250))},
			{Tier: new(strings.Repeat("x", 4096)), RateBps: new(int64(250))},
			{Tier: new("priority")},
			{Tier: new("priority"), RateBps: new(int64(0))},
			{Tier: new("priority"), RateBps: new(int64(10001))},
		} {
			r.reply.Store(rate)
			both(t, 502, "invalid_reply")
		}
		r.reply.Store(nil)
		for _, alter := range []func(*catalogv1.GetOfferResponse){
			func(o *catalogv1.GetOfferResponse) { o.ProductId = "other" },
			func(o *catalogv1.GetOfferResponse) { o.AmountMinor = nil },
			func(o *catalogv1.GetOfferResponse) { o.AmountMinor = new(int64(-1)) },
			func(o *catalogv1.GetOfferResponse) { o.AmountMinor = new(int64(1_000_000_001)) },
			func(o *catalogv1.GetOfferResponse) { o.Currency = "EUR" },
			func(o *catalogv1.GetOfferResponse) { o.Currency = strings.Repeat("X", 4096) },
			func(o *catalogv1.GetOfferResponse) { o.OfferRevision = nil },
			func(o *catalogv1.GetOfferResponse) { o.OfferRevision = new(int64(0)) },
		} {
			offer := &catalogv1.GetOfferResponse{ProductId: product, AmountMinor: new(int64(12345)), Currency: "USD", OfferRevision: new(int64(7))}
			alter(offer)
			c.reply.Store(offer)
			both(t, 502, "invalid_reply")
		}
		c.reply.Store(&catalogv1.GetOfferResponse{ProductId: product, AmountMinor: new(int64(0)), Currency: "USD", OfferRevision: new(int64(7))})
		both(t, 200, `{"amount_minor":0,"rate_bps":250,"fee_minor":0}`)
		c.reply.Store(nil)
		for _, refusal := range []struct {
			code    codes.Code
			status  int
			problem string
		}{
			{codes.PermissionDenied, 403, "forbidden"},
			{codes.FailedPrecondition, 409, "conflict"},
			{codes.NotFound, 404, "not_found"},
			{codes.Internal, 502, "invalid_reply"},
		} {
			c.hold().release <- status.Error(refusal.code, "rejected")
			post(t.Context(), base, "/preview").check(t, refusal.status, refusal.problem)
		}
		r.hold().release <- status.Error(codes.Internal, "internal")
		post(t.Context(), base, "/final").check(t, 502, "invalid_reply")
		both(t, 200, complete)
	})

	t.Run("deadlines", func(t *testing.T) {
		c.hold()
		post(t.Context(), base, "/final").check(t, 504, "timeout")
		r.hold()
		post(t.Context(), base, "/final").check(t, 504, "timeout")
		r.hold()
		post(t.Context(), base, "/preview").check(t, 504, "timeout")

		call := begin(t, base, "/preview", r, c)
		if end, ok := call.offer.Deadline(); !ok || time.Until(end) > 170*time.Millisecond {
			t.Fatalf("expected a short preview deadline on Catalog, got %v", end)
		}
		awaitEnd(t, call.offer)
		if call.rate.Err() != nil {
			t.Fatal("Catalog timeout canceled Rates")
		}
		call.rates.release <- nil
		(<-call.result).check(t, 200, partial)
	})

	t.Run("cancellation", func(t *testing.T) {
		call := begin(t, base, "/final", r, c)
		call.rates.release <- status.Error(codes.Unavailable, "refused")
		awaitEnd(t, call.offer)
		if call.offer.Err() != context.Canceled {
			t.Fatalf("Catalog after mandatory failure: %v", call.offer.Err())
		}
		(<-call.result).check(t, 503, "dependency_unavailable")

		call = begin(t, base, "/final", r, c)
		call.cancel()
		awaitEnd(t, call.offer)
		awaitEnd(t, call.rate)
		if call.offer.Err() != context.Canceled || call.rate.Err() != context.Canceled {
			t.Fatalf("RPC cancellation: Catalog %v Rates %v", call.offer.Err(), call.rate.Err())
		}
		if err := (<-call.result).err; !errors.Is(err, context.Canceled) {
			t.Fatalf("HTTP cancellation: %v", err)
		}
		both(t, 200, complete)
	})

	t.Run("drain", func(t *testing.T) {
		call := begin(t, base, "/final", r, c)
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		ready(t, base, 503)
		post(t.Context(), base, "/final").check(t, 503, "unavailable")
		closeCtx, cancelClose := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer cancelClose()
		dialer := net.Dialer{Timeout: 100 * time.Millisecond}
		stillOpen := errors.New("listener still open")
		_, err := backoff.Retry(closeCtx, func() (struct{}, error) {
			conn, err := dialer.DialContext(closeCtx, "tcp", addr)
			if errors.Is(err, syscall.ECONNREFUSED) {
				return struct{}{}, nil
			}
			if err != nil {
				return struct{}{}, backoff.Permanent(err)
			}
			conn.Close()
			return struct{}{}, stillOpen
		}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
		if err != nil {
			if closeCtx.Err() != nil {
				t.Fatal("listener did not close")
			}
			t.Fatal(err)
		}
		call.rates.release <- nil
		call.catalog.release <- nil
		(<-call.result).check(t, 200, complete)
		if err := cmd.Wait(); err != nil {
			t.Fatal(err)
		}
		output := procLogs.String()
		for _, want := range []string{
			`"content":"rpc client"`,
			`"peer":"rates"`,
			`"peer":"catalog"`,
			`"rpc_method":"/rates.v1.RatesService/GetRate"`,
			`"rpc_method":"/catalog.v1.CatalogService/GetOffer"`,
			`"degraded":"catalog_missing"`,
		} {
			if !strings.Contains(output, want) {
				t.Errorf("missing expected diagnostic %s in calculations logs", want)
			}
		}
	})
}

type pending struct {
	rates, catalog *hold
	rate, offer    context.Context
	cancel         context.CancelFunc
	result         chan response
}

func begin(t *testing.T, base, path string, r *rates, c *catalog) pending {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	call := pending{rates: r.hold(), catalog: c.hold(), cancel: cancel, result: make(chan response, 1)}
	go func() { call.result <- post(ctx, base, path) }()
	wait := func(h *hold) context.Context {
		select {
		case peer := <-h.entered:
			return peer
		case res := <-call.result:
			t.Fatalf("returned before both RPCs started: %+v", res)
		case <-time.After(time.Second):
			t.Fatal("RPC did not start")
		}
		return nil
	}
	call.rate, call.offer = wait(call.rates), wait(call.catalog)
	return call
}

func awaitEnd(t *testing.T, ctx context.Context) {
	t.Helper()
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("RPC context did not end")
	}
}
