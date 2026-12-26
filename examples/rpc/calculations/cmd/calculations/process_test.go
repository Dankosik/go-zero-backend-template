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
	"sync"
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
	refusal       atomic.Pointer[status.Status]
	next          atomic.Pointer[hold]
}

func (c *control) Check(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	c.checks.Add(1)
	return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
}

type hold struct {
	entered chan context.Context
	release chan error
	done    chan struct{}
	close   sync.Once
}

func (h *hold) unblock() {
	h.close.Do(func() { close(h.done) })
}

func (c *control) hold(t *testing.T) *hold {
	t.Helper()
	h := &hold{
		entered: make(chan context.Context, 1),
		release: make(chan error, 1),
		done:    make(chan struct{}),
	}
	c.next.Store(h)
	t.Cleanup(func() {
		c.next.CompareAndSwap(h, nil)
		h.unblock()
	})
	return h
}

func (c *control) begin(ctx context.Context) error {
	c.calls.Add(1)
	if refusal := c.refusal.Load(); refusal != nil {
		return refusal.Err()
	}
	if h := c.next.Swap(nil); h != nil {
		h.entered <- ctx
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-h.release:
			return err
		case <-h.done:
			return context.Canceled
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

func serve(t, cleanupT *testing.T, addr string, register func(*grpc.Server)) *grpc.Server {
	t.Helper()
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer()
	register(g)
	stopped := make(chan error, 1)
	go func() { stopped <- g.Serve(l) }()
	cleanupT.Cleanup(func() {
		g.Stop()
		if err := <-stopped; err != nil {
			cleanupT.Error(err)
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

type calcHarness struct {
	rootT         *testing.T
	addr          string
	base          string
	ratesAddr     string
	catalogAddr   string
	rates         *rates
	catalog       *catalog
	ratesServer   *grpc.Server
	catalogServer *grpc.Server
	cmd           *exec.Cmd
	procLogs      *bytes.Buffer
}

func (h *calcHarness) startRates(t *testing.T) *grpc.Server {
	t.Helper()
	return serve(t, h.rootT, h.ratesAddr, func(g *grpc.Server) {
		healthpb.RegisterHealthServer(g, &h.rates.control)
		ratesv1.RegisterRatesServiceServer(g, h.rates)
	})
}

func (h *calcHarness) startCatalog(t *testing.T) *grpc.Server {
	t.Helper()
	return serve(t, h.rootT, h.catalogAddr, func(g *grpc.Server) {
		healthpb.RegisterHealthServer(g, &h.catalog.control)
		catalogv1.RegisterCatalogServiceServer(g, h.catalog)
	})
}

func (h *calcHarness) both(t *testing.T, status int, want string) {
	t.Helper()
	for _, path := range []string{"/final", "/preview"} {
		post(t.Context(), h.base, path).check(t, status, want)
	}
}

func (h *calcHarness) recovered(t *testing.T) {
	t.Helper()
	ready(t, h.base, 200)
	waitCtx, cancelWait := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancelWait()
	pendingErr := errors.New("dependency unavailable")
	reply, _ := backoff.Retry(waitCtx, func() (response, error) {
		reply := post(waitCtx, h.base, "/final")
		if reply.status != 503 {
			return reply, nil
		}
		reply.check(t, 503, "dependency_unavailable")
		return reply, pendingErr
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	reply.check(t, 200, complete)
	for _, path := range []string{"/final", "/preview"} {
		beforeRate, beforeOffer := h.rates.calls.Load(), h.catalog.calls.Load()
		post(t.Context(), h.base, path).check(t, 200, complete)
		if h.rates.calls.Load() != beforeRate+1 || h.catalog.calls.Load() != beforeOffer+1 {
			t.Fatalf("%s did not query each service exactly once", path)
		}
	}
	if h.rates.checks.Load() == 0 || h.catalog.checks.Load() != 0 {
		t.Fatalf("health checks: Rates %d Catalog %d", h.rates.checks.Load(), h.catalog.checks.Load())
	}
}

func TestCalculations(t *testing.T) {
	addr, ratesAddr, catalogAddr := address(t), address(t), address(t)
	cmd, procLogs := start(t, addr, ratesAddr, catalogAddr)
	h := &calcHarness{
		rootT:       t,
		addr:        addr,
		base:        "http://" + addr,
		ratesAddr:   ratesAddr,
		catalogAddr: catalogAddr,
		rates:       new(rates),
		catalog:     new(catalog),
		cmd:         cmd,
		procLogs:    procLogs,
	}

	if !t.Run("initialStartup", h.testInitialStartup) {
		return
	}
	if !t.Run("startupAndRecovery", h.testStartupAndRecovery) {
		return
	}
	t.Run("invalidReplies", h.testInvalidReplies)
	t.Run("deadlines", h.testDeadlines)
	t.Run("cancellation", h.testCancellation)
	t.Run("drain", h.testDrain)
}

func (h *calcHarness) testInitialStartup(t *testing.T) {
	ready(t, h.base, 503)
	postBody(t.Context(), h.base, "/final", "{}").check(t, 400, "invalid_request")
	postBody(t.Context(), h.base, "/final", `{"tier":"priority","product_id":""}`).check(t, 400, "invalid_request")
	h.both(t, 503, "dependency_unavailable")
	h.ratesServer, h.catalogServer = h.startRates(t), h.startCatalog(t)
	h.recovered(t)
	postBody(t.Context(), h.base, "/final", `{"tier":"standard","product_id":"`+product+`"}`).check(t, 200, `{"amount_minor":12345,"rate_bps":100,"fee_minor":123}`)
}

func (h *calcHarness) testStartupAndRecovery(t *testing.T) {
	h.catalogServer.Stop()
	ready(t, h.base, 200)
	post(t.Context(), h.base, "/final").check(t, 503, "dependency_unavailable")
	post(t.Context(), h.base, "/preview").check(t, 200, partial)
	h.catalogServer = h.startCatalog(t)
	h.recovered(t)

	h.ratesServer.Stop()
	ready(t, h.base, 503)
	h.both(t, 503, "dependency_unavailable")
	h.ratesServer = h.startRates(t)
	h.recovered(t)
}

func (h *calcHarness) testInvalidReplies(t *testing.T) {
	t.Cleanup(func() {
		h.rates.refusal.Store(nil)
		h.catalog.refusal.Store(nil)
		h.rates.reply.Store(nil)
		h.catalog.reply.Store(nil)
	})
	for _, rate := range []*ratesv1.GetRateResponse{
		{RateBps: new(int64(250))},
		{Tier: new("standard"), RateBps: new(int64(250))},
		{Tier: new(strings.Repeat("x", 4096)), RateBps: new(int64(250))},
		{Tier: new("priority")},
		{Tier: new("priority"), RateBps: new(int64(0))},
		{Tier: new("priority"), RateBps: new(int64(10001))},
	} {
		h.rates.reply.Store(rate)
		h.both(t, 502, "invalid_reply")
	}
	h.rates.reply.Store(nil)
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
		h.catalog.reply.Store(offer)
		h.both(t, 502, "invalid_reply")
	}
	h.catalog.reply.Store(&catalogv1.GetOfferResponse{ProductId: product, AmountMinor: new(int64(0)), Currency: "USD", OfferRevision: new(int64(7))})
	h.both(t, 200, `{"amount_minor":0,"rate_bps":250,"fee_minor":0}`)
	h.catalog.reply.Store(nil)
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
		h.catalog.refusal.Store(status.New(refusal.code, "rejected"))
		post(t.Context(), h.base, "/preview").check(t, refusal.status, refusal.problem)
	}
	h.catalog.refusal.Store(nil)
	h.rates.refusal.Store(status.New(codes.Internal, "internal"))
	post(t.Context(), h.base, "/final").check(t, 502, "invalid_reply")
	h.rates.refusal.Store(nil)
	h.both(t, 200, complete)
}

func (h *calcHarness) testDeadlines(t *testing.T) {
	h.catalog.hold(t)
	post(t.Context(), h.base, "/final").check(t, 504, "timeout")
	h.rates.hold(t)
	post(t.Context(), h.base, "/final").check(t, 504, "timeout")
	h.rates.hold(t)
	post(t.Context(), h.base, "/preview").check(t, 504, "timeout")

	call := begin(t, h.base, "/preview", h.rates, h.catalog)
	if end, ok := call.offer.Deadline(); !ok || time.Until(end) > 170*time.Millisecond {
		t.Fatalf("expected a short preview deadline on Catalog, got %v", end)
	}
	awaitEnd(t, call.offer)
	if call.rate.Err() != nil {
		t.Fatal("Catalog timeout canceled Rates")
	}
	call.rates.release <- nil
	(<-call.result).check(t, 200, partial)
}

func (h *calcHarness) testCancellation(t *testing.T) {
	call := begin(t, h.base, "/final", h.rates, h.catalog)
	call.rates.release <- status.Error(codes.Unavailable, "refused")
	awaitEnd(t, call.offer)
	if call.offer.Err() != context.Canceled {
		t.Fatalf("Catalog after mandatory failure: %v", call.offer.Err())
	}
	(<-call.result).check(t, 503, "dependency_unavailable")

	call = begin(t, h.base, "/final", h.rates, h.catalog)
	call.cancel()
	awaitEnd(t, call.offer)
	awaitEnd(t, call.rate)
	if call.offer.Err() != context.Canceled || call.rate.Err() != context.Canceled {
		t.Fatalf("RPC cancellation: Catalog %v Rates %v", call.offer.Err(), call.rate.Err())
	}
	if err := (<-call.result).err; !errors.Is(err, context.Canceled) {
		t.Fatalf("HTTP cancellation: %v", err)
	}
	h.both(t, 200, complete)
}

func (h *calcHarness) testDrain(t *testing.T) {
	call := begin(t, h.base, "/final", h.rates, h.catalog)
	if err := h.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	ready(t, h.base, 503)
	post(t.Context(), h.base, "/final").check(t, 503, "unavailable")
	closeCtx, cancelClose := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer cancelClose()
	dialer := net.Dialer{Timeout: 100 * time.Millisecond}
	stillOpen := errors.New("listener still open")
	_, err := backoff.Retry(closeCtx, func() (struct{}, error) {
		conn, err := dialer.DialContext(closeCtx, "tcp", h.addr)
		if errors.Is(err, syscall.ECONNREFUSED) {
			return struct{}{}, nil
		}
		if errors.Is(err, syscall.ECONNRESET) {
			return struct{}{}, err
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
	if err := h.cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	output := h.procLogs.String()
	for _, want := range []string{
		`"msg":"rpc client"`,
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
	call := pending{rates: r.hold(t), catalog: c.hold(t), cancel: cancel, result: make(chan response, 1)}
	var wg sync.WaitGroup
	wg.Go(func() {
		call.result <- post(ctx, base, path)
	})
	t.Cleanup(func() {
		cancel()
		call.rates.unblock()
		call.catalog.unblock()
		wg.Wait()
	})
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
