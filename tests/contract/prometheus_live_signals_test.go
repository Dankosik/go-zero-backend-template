//go:build integration && promtest

package contract_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/riverqueue/river"
	"github.com/zeromicro/go-zero/rest"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/pgtest"
)

type mailSignalArgs struct {
	Mode string `json:"mode"`
}

func (mailSignalArgs) Kind() string { return "mail_send_v1" }

type publishSignalArgs struct {
	Mode string `json:"mode"`
}

func (publishSignalArgs) Kind() string { return "publish_event_v1" }

type mailSignalWorker struct {
	river.WorkerDefaults[mailSignalArgs]
}

func (mailSignalWorker) Work(_ context.Context, job *river.Job[mailSignalArgs]) error {
	if job.Args.Mode == "fail" {
		return errors.New("simulated_mail_failure")
	}
	return nil
}

type publishSignalWorker struct {
	river.WorkerDefaults[publishSignalArgs]
}

func (publishSignalWorker) Work(_ context.Context, job *river.Job[publishSignalArgs]) error {
	if job.Args.Mode == "panic" {
		panic("simulated_publish_panic")
	}
	return nil
}

type signalRatesServer struct {
	ratesv1.UnimplementedRatesServiceServer
	enteredSlow chan struct{}
	releaseSlow chan struct{}
	slowOnce    sync.Once
}

func (s *signalRatesServer) GetRate(ctx context.Context, req *ratesv1.GetRateRequest) (*ratesv1.GetRateResponse, error) {
	switch req.GetTier() {
	case "ok":
		peer.ObserveAccess(ctx, local.CallerDelegated, local.AccessAllowed)
		return &ratesv1.GetRateResponse{Tier: new("ok"), RateBps: new(int64(100))}, nil
	case "denied":
		peer.ObserveAccess(ctx, local.CallerDelegated, local.AccessActionDenied)
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	case "source_unavailable":
		peer.ObserveAccess(ctx, local.CallerDelegated, local.AccessSourceUnavailable)
		return nil, status.Error(codes.Unavailable, "source unavailable")
	case "slow_overload":
		s.slowOnce.Do(func() { close(s.enteredSlow) })
		select {
		case <-s.releaseSlow:
			return &ratesv1.GetRateResponse{Tier: new("slow_overload"), RateBps: new(int64(100))}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	case "timeout":
		select {
		case <-time.After(500 * time.Millisecond):
			return &ratesv1.GetRateResponse{Tier: new("timeout"), RateBps: new(int64(100))}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	default:
		return nil, status.Error(codes.InvalidArgument, "unknown tier")
	}
}

type promServer struct {
	baseURL string
	client  *http.Client
}

func startPrometheus(t *testing.T, rulesPath string) *promServer {
	t.Helper()
	promBin, err := exec.LookPath("prometheus")
	if err != nil {
		t.Fatalf("prometheus binary not found on PATH: %v", err)
	}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listenAddr := ln.Addr().String()
	_ = ln.Close()

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "prometheus.yml")
	absRules, err := filepath.Abs(rulesPath)
	if err != nil {
		t.Fatal(err)
	}
	cfg := fmt.Sprintf("global:\n  scrape_interval: 15s\n  evaluation_interval: 1s\nrule_files:\n  - %q\n", absRules)
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}

	var stderr bytes.Buffer
	cmd := exec.CommandContext(t.Context(), promBin,
		"--config.file="+cfgPath,
		"--storage.tsdb.path="+filepath.Join(dir, "data"),
		"--web.listen-address="+listenAddr,
		"--web.enable-otlp-receiver",
	)
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	client := &http.Client{Timeout: 5 * time.Second}
	baseURL := "http://" + listenAddr
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get(baseURL + "/-/ready")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return &promServer{baseURL: baseURL, client: client}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("prometheus did not become ready: %s", stderr.String())
	return nil
}

func startOTLPProxy(t *testing.T, prom *promServer) (endpoint, caFile string) {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.URL.Path != "/v1/metrics" {
			w.WriteHeader(http.StatusOK)
			return
		}
		req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, prom.baseURL+"/api/v1/otlp/v1/metrics", bytes.NewReader(body))
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		req.Header.Set("Content-Type", r.Header.Get("Content-Type"))
		if enc := r.Header.Get("Content-Encoding"); enc != "" {
			req.Header.Set("Content-Encoding", enc)
		}
		resp, err := prom.client.Do(req)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		w.WriteHeader(resp.StatusCode)
	}))
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	caPath := filepath.Join(t.TempDir(), "ca.pem")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(caPath, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return strings.TrimPrefix(srv.URL, "https://"), caPath
}

type promQueryResponse struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string `json:"metric"`
			Value  []any             `json:"value"`
			Values [][]any           `json:"values"`
		} `json:"result"`
	} `json:"data"`
	Error string `json:"error"`
}

func (p *promServer) query(t *testing.T, expr string) promQueryResponse {
	t.Helper()
	u := p.baseURL + "/api/v1/query?query=" + url.QueryEscape(expr)
	resp, err := p.client.Get(u)
	if err != nil {
		t.Fatalf("query %q failed: %v", expr, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var out promQueryResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode query %q response: %v (raw=%s)", expr, err, raw)
	}
	if resp.StatusCode != http.StatusOK || out.Status != "success" {
		t.Fatalf("query %q returned HTTP %d status=%q err=%q", expr, resp.StatusCode, out.Status, out.Error)
	}
	return out
}

func (p *promServer) queryRange(t *testing.T, expr string, start, end time.Time) promQueryResponse {
	t.Helper()
	q := url.Values{}
	q.Set("query", expr)
	q.Set("start", strconv.FormatInt(start.Unix(), 10))
	q.Set("end", strconv.FormatInt(end.Unix(), 10))
	q.Set("step", "1s")
	resp, err := p.client.Get(p.baseURL + "/api/v1/query_range?" + q.Encode())
	if err != nil {
		t.Fatalf("query_range %q failed: %v", expr, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var out promQueryResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode query_range %q response: %v", expr, err)
	}
	if resp.StatusCode != http.StatusOK || out.Status != "success" {
		t.Fatalf("query_range %q returned HTTP %d status=%q err=%q", expr, resp.StatusCode, out.Status, out.Error)
	}
	return out
}

type promAlert struct {
	Labels map[string]string `json:"labels"`
	State  string            `json:"state"`
}

func (p *promServer) alerts(t *testing.T) map[string][]promAlert {
	t.Helper()
	resp, err := p.client.Get(p.baseURL + "/api/v1/alerts")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body struct {
		Status string `json:"status"`
		Data   struct {
			Alerts []promAlert `json:"alerts"`
		} `json:"data"`
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || body.Status != "success" {
		t.Fatalf("alerts returned HTTP %d status=%q", resp.StatusCode, body.Status)
	}
	out := map[string][]promAlert{}
	for _, a := range body.Data.Alerts {
		name := a.Labels["alertname"]
		out[name] = append(out[name], a)
	}
	return out
}

func saveOtelGlobals(t *testing.T) {
	t.Helper()
	prevTP := otel.GetTracerProvider()
	prevMP := otel.GetMeterProvider()
	prevProp := otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetMeterProvider(prevMP)
		otel.SetTextMapPropagator(prevProp)
	})
}

func emitRPCSignals(t *testing.T, telCfg telemetry.Config) {
	t.Helper()
	rtRPC, err := telemetry.Start(t.Context(), "invitations-rpc", telCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := rtRPC.Shutdown(2 * time.Second); err != nil {
			t.Error(err)
		}
	}()
	rpcAddr := address(t)
	rpcSvc := &signalRatesServer{
		enteredSlow: make(chan struct{}),
		releaseSlow: make(chan struct{}),
	}
	rpcServer, err := peer.NewServer("invitations-rpc", local.Config{
		Profile: "local", ListenOn: rpcAddr, TimeoutMillis: 1500, MaxBytes: 1024, MaxConcurrent: 1,
	}, func(s *grpc.Server) {
		ratesv1.RegisterRatesServiceServer(s, rpcSvc)
	})
	if err != nil {
		t.Fatal(err)
	}
	rpcErrCh := make(chan error, 1)
	go func() {
		rpcErrCh <- rpcServer.Serve(t.Context())
	}()
	defer func() {
		rpcServer.Stop()
		if err := <-rpcErrCh; err != nil {
			t.Errorf("rpcServer.Serve returned %v", err)
		}
	}()
	rpcConn, err := rpcclient.ConnectLocal("rates", rpcclient.Caller{
		ListenOn: "127.0.0.1:8080", TimeoutMillis: 1500, MaxBytes: 1024,
	}, rpcclient.Target{Target: rpcAddr, TimeoutMillis: 150})
	if err != nil {
		t.Fatal(err)
	}
	defer rpcConn.Close()
	readyDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(readyDeadline) && !rpcclient.Ready(t.Context(), rpcConn) {
		time.Sleep(25 * time.Millisecond)
	}
	if !rpcclient.Ready(t.Context(), rpcConn) {
		t.Fatal("RPC server did not become ready")
	}
	ratesClient := ratesv1.NewRatesServiceClient(rpcConn)
	for range 2 {
		_, _ = ratesClient.GetRate(t.Context(), &ratesv1.GetRateRequest{Tier: new("ok")})
		_, _ = ratesClient.GetRate(t.Context(), &ratesv1.GetRateRequest{Tier: new("denied")})
		_, _ = ratesClient.GetRate(t.Context(), &ratesv1.GetRateRequest{Tier: new("source_unavailable")})
		_, _ = ratesClient.GetRate(t.Context(), &ratesv1.GetRateRequest{Tier: new("timeout")})
		tightCtx, tightCancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		_, _ = ratesClient.GetRate(tightCtx, &ratesv1.GetRateRequest{Tier: new("ok")})
		tightCancel()
		time.Sleep(150 * time.Millisecond)
	}
	rpcSlowDone := make(chan error, 1)
	go func() {
		_, err := ratesClient.GetRate(t.Context(), &ratesv1.GetRateRequest{Tier: new("slow_overload")})
		rpcSlowDone <- err
	}()
	select {
	case <-rpcSvc.enteredSlow:
	case err := <-rpcSlowDone:
		t.Fatalf("RPC overload probe returned before entering the handler: %v", err)
	}
	_, overloadErr := ratesClient.GetRate(t.Context(), &ratesv1.GetRateRequest{Tier: new("ok")})
	close(rpcSvc.releaseSlow)
	if err := <-rpcSlowDone; err != nil {
		t.Fatalf("RPC overload probe failed: %v", err)
	}
	if status.Code(overloadErr) != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted under RPC overload, got %v", overloadErr)
	}
	time.Sleep(250 * time.Millisecond)
}

func TestPrometheusLiveDashboardAndRules(t *testing.T) {
	saveOtelGlobals(t)
	root := filepath.Join("..", "..")
	rulesPath := filepath.Join(root, "docs", "operations", "observability", "prometheus-rules.yaml")
	rulesTestPath := filepath.Join(root, "docs", "operations", "observability", "prometheus-rules-test.yaml")
	dash := readDashboard(t)

	promtoolBin, err := exec.LookPath("promtool")
	if err != nil {
		t.Fatalf("promtool binary not found on PATH: %v", err)
	}
	for _, args := range [][]string{
		{"check", "rules", rulesPath},
		{"test", "rules", rulesTestPath},
	} {
		out, err := exec.CommandContext(t.Context(), promtoolBin, args...).CombinedOutput()
		if err != nil {
			t.Fatalf("promtool %v failed: %v\n%s", args, err, out)
		}
	}

	prom := startPrometheus(t, rulesPath)
	otlpEndpoint, caFile := startOTLPProxy(t, prom)
	telCfg := telemetry.Config{
		Enabled:          true,
		Endpoint:         otlpEndpoint,
		CAFile:           caFile,
		SampleRatio:      1,
		ExportIntervalMs: 100,
	}

	pgCluster := pgtest.Start(t)
	ordersRoot := filepath.Join(root, "examples", "messaging", "orders")
	pgCluster.Provision(t, ordersRoot, "orders", "app,worker")

	startupCtx, cancelStartup := context.WithTimeout(t.Context(), 5*time.Second)
	appPGCfg := pgCluster.Config("orders_app")
	appPGCfg.MaxConns = 1
	appPool, err := postgres.NewPool(startupCtx, "orders", appPGCfg)
	if err != nil {
		cancelStartup()
		t.Fatal(err)
	}
	defer appPool.Close()

	workerPool, err := postgres.NewWorkerPool(startupCtx, "orders", pgCluster.Config("orders_worker"))
	cancelStartup()
	if err != nil {
		t.Fatal(err)
	}
	defer workerPool.Close()

	startTime := time.Now().Add(-5 * time.Second)
	var readyFlag atomic.Bool
	readyFlag.Store(true)
	enteredHTTP := make(chan struct{})
	releaseHTTP := make(chan struct{})

	httpCfg := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1500, MaxBytes: 1024, MaxConcurrent: 1}
	buildRouter := func() *rest.Serverless {
		srv, err := web.NewNoStore("invitations", httpCfg, func(context.Context) bool { return readyFlag.Load() })
		if err != nil {
			t.Fatal(err)
		}
		dbObs := postgres.Observer{Pool: appPool, Message: "invitations postgres"}
		degradedCatalog := web.MustDegradedReason("catalog_missing")
		srv.Routes.AddRoutes([]rest.Route{{
			Method: http.MethodPost,
			Path:   "/v1/invitations",
			Handler: func(w http.ResponseWriter, r *http.Request) {
				const ref = "0123456789abcdef"
				switch r.Header.Get("X-Case") {
				case "ok":
					web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
					web.ObserveOperation(w, ref, local.OutcomeCreated)
					conn, err := dbObs.Acquire(r.Context(), 200*time.Millisecond, 0)
					if err != nil {
						web.DependencyUnavailable(w)
						return
					}
					var one int
					qStart := time.Now()
					err = conn.QueryRow(r.Context(), "SELECT 1").Scan(&one)
					conn.Release()
					_ = dbObs.Observe(r.Context(), "write", qStart, err)
					_ = dbObs.Report(r.Context(), "commit", time.Now(), nil)
					web.JSON(w, http.StatusCreated, map[string]string{"ok": "1"}, "/v1/invitations/1")
				case "denied":
					web.ObserveAccess(w, local.CallerUser, local.AccessActionDenied)
					web.Problem(w, http.StatusForbidden)
				case "source_unavailable":
					web.ObserveAccess(w, local.CallerUnknown, local.AccessSourceUnavailable)
					web.DependencyUnavailable(w)
				case "degraded":
					web.ObserveDegraded(w, degradedCatalog)
					web.JSON(w, http.StatusOK, map[string]string{"degraded": "1"}, "")
				case "dep_unavailable":
					web.ObserveOperation(w, ref, local.OutcomeUnavailable)
					web.DependencyUnavailable(w)
				case "db_acquire_timeout":
					web.ObserveOperation(w, ref, local.OutcomeUnavailable)
					_, _ = dbObs.Acquire(r.Context(), 40*time.Millisecond, 0)
					web.DependencyUnavailable(w)
				case "db_stmt_timeout":
					web.ObserveOperation(w, ref, local.OutcomeTimeout)
					conn, err := dbObs.Acquire(r.Context(), 200*time.Millisecond, 0)
					if err != nil {
						web.DependencyUnavailable(w)
						return
					}
					tx, err := conn.Begin(r.Context())
					if err == nil {
						_, _ = tx.Exec(r.Context(), "SET LOCAL statement_timeout = '20ms'")
						qStart := time.Now()
						_, qErr := tx.Exec(r.Context(), "SELECT pg_sleep(0.2)")
						_ = dbObs.Observe(r.Context(), "write", qStart, qErr)
						_ = tx.Rollback(r.Context())
					}
					conn.Release()
					web.Problem(w, http.StatusGatewayTimeout)
				case "commit_unknown":
					web.ObserveOperation(w, ref, local.OutcomeUnknown)
					postgres.Observe(r.Context(), appPool, postgres.Observation{
						Message: "invitations postgres",
						Phase:   "commit",
						Elapsed: 200 * time.Millisecond,
						Outcome: "outcome_unknown",
						Cause:   "connection",
					})
					web.OutcomeUnknown(w)
				case "panic":
					panic("synthetic_http_panic")
				case "slow":
					close(enteredHTTP)
					<-releaseHTTP
					web.JSON(w, http.StatusOK, map[string]string{"ok": "1"}, "")
				}
			},
		}})
		rt, err := rest.NewServerless(srv.Routes)
		if err != nil {
			t.Fatal(err)
		}
		return rt
	}

	callHTTP := func(rt *rest.Serverless, method, path, caseName string) int {
		req := httptest.NewRequest(method, path, http.NoBody)
		if caseName != "" {
			req.Header.Set("X-Case", caseName)
		}
		w := httptest.NewRecorder()
		rt.Serve(w, req)
		return w.Code
	}

	rtReplica1, err := telemetry.Start(t.Context(), "invitations", telCfg)
	if err != nil {
		t.Fatal(err)
	}
	stopPool1 := postgres.ObservePool(appPool, "app")
	router1 := buildRouter()
	for range 3 {
		if code := callHTTP(router1, http.MethodPost, "/v1/invitations", "ok"); code != http.StatusCreated {
			t.Fatalf("replica1 ok returned %d", code)
		}
		_ = callHTTP(router1, http.MethodGet, "/readyz", "")
		_ = callHTTP(router1, http.MethodPost, "/v1/invitations", "denied")
	}
	time.Sleep(250 * time.Millisecond)
	stopPool1()
	if err := rtReplica1.Shutdown(2 * time.Second); err != nil {
		t.Fatal(err)
	}

	rtReplica2, err := telemetry.Start(t.Context(), "invitations", telCfg)
	if err != nil {
		t.Fatal(err)
	}
	stopPool2 := postgres.ObservePool(appPool, "app")
	router2 := buildRouter()
	for range 2 {
		postgres.Observe(t.Context(), appPool, postgres.Observation{
			Message: "invitations postgres",
			Phase:   "lookup",
			Outcome: "not_found",
			Cause:   "not_found",
		})
		if code := callHTTP(router2, http.MethodPost, "/v1/invitations", "ok"); code != http.StatusCreated {
			t.Fatalf("replica2 ok returned %d", code)
		}
		_ = callHTTP(router2, http.MethodGet, "/readyz", "")
	}
	time.Sleep(350 * time.Millisecond)

	if active := prom.alerts(t); len(active) != 0 {
		t.Fatalf("expected 0 active alerts in healthy baseline, got %v", active)
	}
	instCount := prom.query(t, `count(db_pool_connections{job="invitations", state="max"})`)
	if len(instCount.Data.Result) != 1 || instCount.Data.Result[0].Value[1] != "2" {
		t.Fatalf("expected 2 distinct replica instances in Prometheus, got %+v", instCount.Data.Result)
	}

	readyFlag.Store(false)
	db := postgres.Observer{Pool: appPool, Message: "invitations postgres"}
	aborted := errors.Join(postgres.ErrCommitAborted, &pgconn.PgError{Code: pgerrcode.SerializationFailure})
	_ = db.Report(t.Context(), "commit", time.Now(), aborted)
	_ = callHTTP(router2, http.MethodGet, "/readyz", "")
	_ = callHTTP(router2, http.MethodPost, "/v1/invitations", "source_unavailable")
	_ = callHTTP(router2, http.MethodPost, "/v1/invitations", "degraded")
	_ = callHTTP(router2, http.MethodPost, "/v1/invitations", "dep_unavailable")
	_ = callHTTP(router2, http.MethodPost, "/v1/invitations", "db_stmt_timeout")
	_ = callHTTP(router2, http.MethodPost, "/v1/invitations", "commit_unknown")
	_ = callHTTP(router2, http.MethodPost, "/v1/invitations", "panic")

	slowDone := make(chan struct{})
	go func() {
		defer close(slowDone)
		_ = callHTTP(router2, http.MethodPost, "/v1/invitations", "slow")
	}()
	select {
	case <-enteredHTTP:
	case <-slowDone:
		t.Fatal("HTTP overload probe returned before entering the handler")
	}
	_ = callHTTP(router2, http.MethodPost, "/v1/invitations", "ok")
	close(releaseHTTP)
	<-slowDone

	heldConn, err := appPool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_ = callHTTP(router2, http.MethodPost, "/v1/invitations", "db_acquire_timeout")
	time.Sleep(250 * time.Millisecond)
	_ = callHTTP(router2, http.MethodGet, "/readyz", "")
	_ = callHTTP(router2, http.MethodPost, "/v1/invitations", "source_unavailable")
	_ = callHTTP(router2, http.MethodPost, "/v1/invitations", "degraded")
	_ = callHTTP(router2, http.MethodPost, "/v1/invitations", "dep_unavailable")
	_ = callHTTP(router2, http.MethodPost, "/v1/invitations", "panic")
	_ = callHTTP(router2, http.MethodPost, "/v1/invitations", "db_acquire_timeout")
	time.Sleep(250 * time.Millisecond)
	heldConn.Release()
	_ = db.Report(t.Context(), "commit", time.Now(), aborted)
	_ = callHTTP(router2, http.MethodPost, "/v1/invitations", "db_stmt_timeout")

	readyFlag.Store(true)
	if code := callHTTP(router2, http.MethodGet, "/readyz", ""); code != http.StatusOK {
		t.Fatalf("recovered /readyz returned %d", code)
	}
	if code := callHTTP(router2, http.MethodPost, "/v1/invitations", "ok"); code != http.StatusCreated {
		t.Fatalf("recovered POST returned %d", code)
	}
	time.Sleep(350 * time.Millisecond)
	stopPool2()
	if err := rtReplica2.Shutdown(2 * time.Second); err != nil {
		t.Fatal(err)
	}

	emitRPCSignals(t, telCfg)

	rtWorker, err := telemetry.Start(t.Context(), "invitations-jobs", telCfg)
	if err != nil {
		t.Fatal(err)
	}
	stopWorkerPool := postgres.ObservePool(workerPool, "worker")
	inserter, err := enqueue.NewInserter()
	if err != nil {
		t.Fatal(err)
	}
	insertRiverJob := func(args river.JobArgs, queue string, maxAttempts int) int64 {
		var id int64
		if err := pgx.BeginFunc(t.Context(), appPool, func(tx pgx.Tx) error {
			res, err := inserter.InsertTx(t.Context(), tx, args, &river.InsertOpts{Queue: queue, MaxAttempts: maxAttempts})
			if err != nil {
				return err
			}
			id = res.Job.ID
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return id
	}

	okJob1 := insertRiverJob(mailSignalArgs{Mode: "ok"}, "mail", 1)
	failJob1 := insertRiverJob(mailSignalArgs{Mode: "fail"}, "mail", 1)
	panicJob1 := insertRiverJob(publishSignalArgs{Mode: "panic"}, "publish", 1)

	reg := jobs.NewRegistry()
	jobs.Register(reg, "mail", 2, mailSignalWorker{})
	jobs.Register(reg, "publish", 2, publishSignalWorker{})
	runCtx, cancelRun := context.WithCancel(t.Context())
	defer cancelRun()
	runDone := make(chan error, 1)
	go func() { runDone <- jobs.Run(runCtx, workerPool, reg) }()

	adminDB, err := pgx.Connect(t.Context(), pgCluster.AdminDSN("orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = adminDB.Close(context.Background()) }()
	pgtest.AwaitSQL(t, adminDB, 15*time.Second, 25*time.Millisecond,
		`SELECT (SELECT state='completed' FROM app.river_job WHERE id=$1)
		    AND (SELECT state='discarded' FROM app.river_job WHERE id=$2)
		    AND (SELECT state='discarded' FROM app.river_job WHERE id=$3)`,
		okJob1, failJob1, panicJob1)
	time.Sleep(250 * time.Millisecond)

	okJob2 := insertRiverJob(mailSignalArgs{Mode: "ok"}, "mail", 1)
	pgtest.AwaitSQL(t, adminDB, 15*time.Second, 25*time.Millisecond,
		`SELECT state='completed' FROM app.river_job WHERE id=$1`, okJob2)
	time.Sleep(350 * time.Millisecond)

	cancelRun()
	if err := <-runDone; err != nil {
		t.Fatalf("jobs.Run returned %v", err)
	}
	stopWorkerPool()
	if err := rtWorker.Shutdown(2 * time.Second); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(10 * time.Second)
	var liveAlerts map[string][]promAlert
	for {
		liveAlerts = prom.alerts(t)
		if len(liveAlerts["BackendRiverJobExhausted"]) == 2 && len(liveAlerts["BackendRiverJobPanic"]) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected mail and publish exhaustion plus a publish panic, got %v", liveAlerts)
		}
		time.Sleep(200 * time.Millisecond)
	}
	for _, sustained := range []string{
		"BackendAccessSourceUnavailable",
		"BackendHTTPAdmissionRejected",
		"BackendHTTPDependencyFailure",
		"BackendReadinessFailing",
		"BackendRPCOverload",
		"BackendRPCClientDependencyFailure",
		"BackendDBPoolAcquireRejected",
		"BackendDBOperationErrors",
	} {
		if len(liveAlerts[sustained]) == 0 {
			t.Errorf("expected sustained alert %s to activate in live Prometheus, got %v", sustained, liveAlerts)
		}
	}

	endTime := time.Now().Add(time.Second)
	panels := map[string]promQueryResponse{}
	for _, p := range dash.Panels {
		if p.Type == "row" || p.Type == "text" {
			continue
		}
		for _, tgt := range p.Targets {
			expr := strings.ReplaceAll(tgt.Expr, "$job", ".+")
			expr = strings.ReplaceAll(expr, "$__rate_interval", "2m")
			instant := prom.query(t, expr)
			panels[fmt.Sprintf("%d/%s", p.ID, tgt.RefID)] = instant
			if len(instant.Data.Result) == 0 {
				t.Errorf("panel %d (%s/%s) returned empty instant vector on real data: %s", p.ID, p.Title, tgt.RefID, expr)
			}
			ranged := prom.queryRange(t, expr, startTime, endTime)
			if len(ranged.Data.Result) == 0 {
				t.Errorf("panel %d (%s/%s) returned empty range matrix on real data: %s", p.ID, p.Title, tgt.RefID, expr)
			}
		}
	}
	for id, name := range map[string]string{
		"1/A": "BackendReadinessFailing",
		"2/A": "BackendCommitOutcomeUnknown",
		"2/B": "BackendHTTPOutcomeUnknown",
		"3/A": "BackendRiverJobExhausted",
		"3/B": "BackendRiverJobPanic",
	} {
		alerts := liveAlerts[name]
		samples := panels[id].Data.Result
		if len(alerts) == 0 || len(samples) != len(alerts) {
			t.Errorf("panel %s: expected active %s alerts %v, got %v", id, name, alerts, samples)
		}
		for _, alert := range alerts {
			if name != "BackendReadinessFailing" && alert.State != "firing" {
				t.Errorf("expected immediate alert %s to fire, got %s", name, alert.State)
			}
			labels := maps.Clone(alert.Labels)
			labels["__name__"] = "ALERTS"
			labels["alertstate"] = alert.State
			found := false
			for _, sample := range samples {
				if maps.Equal(sample.Metric, labels) && sample.Value[1] == "1" {
					found = true
				}
			}
			if !found {
				t.Errorf("panel %s: expected 1 for %v, got %v", id, labels, samples)
			}
		}
	}
	misses := prom.query(t, `db_operations_total{job="invitations",db_outcome="not_found"}`)
	if len(misses.Data.Result) != 1 || misses.Data.Result[0].Value[1] != "2" {
		t.Fatalf("missing normal PostgreSQL lookup outcomes: %v", misses.Data.Result)
	}
	wantErrors := map[[3]string]bool{
		{"write", "timeout", pgerrcode.QueryCanceled}:         true,
		{"commit", "aborted", pgerrcode.SerializationFailure}: true,
	}
	for _, sample := range panels["14/A"].Data.Result {
		key := [3]string{sample.Metric["db_phase"], sample.Metric["db_outcome"], sample.Metric["db_cause"]}
		rawRate, _ := sample.Value[1].(string)
		rate, err := strconv.ParseFloat(rawRate, 64)
		if !wantErrors[key] || err != nil || !(rate > 0) {
			t.Errorf("unexpected PostgreSQL error series or rate: %v", sample)
		}
		delete(wantErrors, key)
	}
	if len(wantErrors) != 0 {
		t.Errorf("PostgreSQL errors panel is missing %v", wantErrors)
	}

	acquiredNow := prom.query(t, `max(db_pool_connections{job="invitations", db_pool_role="app", state="acquired"})`)
	if len(acquiredNow.Data.Result) != 1 || acquiredNow.Data.Result[0].Value[1] != "0" {
		t.Fatalf("expected recovered app pool acquired connections = 0, got %+v", acquiredNow.Data.Result)
	}
}
