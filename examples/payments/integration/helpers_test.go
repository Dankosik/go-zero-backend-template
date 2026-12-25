//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/examples/payments/provider"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/probe"
)

func captureLogs(t testing.TB) *probe.SyncBuffer {
	t.Helper()
	buf := &probe.SyncBuffer{}
	prev := slog.Default()
	slog.SetDefault(local.NewLogger(buf))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

type commitTracer struct {
	onCommit func()
	once     sync.Once
}

func (c *commitTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.EqualFold(data.SQL, "commit") && c.onCommit != nil {
		c.once.Do(c.onCommit)
	}
	return ctx
}

func (*commitTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type nthCommitTracer struct {
	target  int
	onMatch func()
	mu      sync.Mutex
	count   int
}

func (c *nthCommitTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.EqualFold(data.SQL, "commit") {
		c.mu.Lock()
		c.count++
		n := c.count
		c.mu.Unlock()
		if n == c.target && c.onMatch != nil {
			c.onMatch()
		}
	}
	return ctx
}

func (*nthCommitTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type receiptInsertBarrierTracer struct {
	target   int32
	arrivals atomic.Int32
	release  chan struct{}
	once     sync.Once
}

func (b *receiptInsertBarrierTracer) Release() {
	b.once.Do(func() { close(b.release) })
}

func (b *receiptInsertBarrierTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "INSERT INTO app.request_receipt") {
		if b.arrivals.Add(1) >= b.target {
			b.Release()
		}
		select {
		case <-b.release:
		case <-ctx.Done():
		}
	}
	return ctx
}

func (*receiptInsertBarrierTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func connectAdmin(t *testing.T, ctx context.Context, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = conn.Close(cleanCtx)
	})
	return conn
}

func openPool(t *testing.T, owner string, cfg postgres.Config) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, owner, cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func openWorkerPool(t *testing.T, owner string, cfg postgres.Config) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, owner, cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	addr := ln.Addr().String()
	check(t, ln.Close())
	return addr
}

func waitReadyProc(t *testing.T, baseURL string, proc *probe.Process) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pending := errors.New("api not ready")
	var last probe.HTTPResult
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		select {
		case <-proc.Done():
			if err := proc.Wait(); err != nil {
				return struct{}{}, backoff.Permanent(fmt.Errorf("process exited early: %w", err))
			}
			return struct{}{}, backoff.Permanent(errors.New("process exited early without error"))
		default:
		}
		last = probe.Get(ctx, baseURL+"/readyz", 4096)
		if last.Err == nil && last.Status == http.StatusOK {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(50*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("api %s did not become ready (status=%d err=%v retry=%v):\n%s", baseURL, last.Status, last.Err, err, proc.Output())
	}
}

func postPayment(t *testing.T, baseURL, idemKey string, body map[string]any) (int, []byte, string) {
	t.Helper()
	raw, err := json.Marshal(body)
	check(t, err)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, baseURL+"/v1/payments", bytes.NewReader(raw))
	check(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", `"`+idemKey+`"`)
	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	resp, err := client.Do(req)
	check(t, err)
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	check(t, err)
	return resp.StatusCode, out, resp.Header.Get("Location")
}

func getPayment(t *testing.T, baseURL, paymentID string) (int, svc.PaymentView) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/v1/payments/"+paymentID, http.NoBody)
	check(t, err)
	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	resp, err := client.Do(req)
	check(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	check(t, err)
	var view svc.PaymentView
	if resp.StatusCode == http.StatusOK {
		check(t, json.Unmarshal(raw, &view))
	}
	return resp.StatusCode, view
}

func startTLSProviderStub(t *testing.T, apiKey string, handler http.Handler) (string, string, string) {
	t.Helper()
	srv := httptest.NewTestServer(t, handler)
	srv.StartTLS()
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.crt")
	keyPath := filepath.Join(dir, "api.key")
	check(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600))
	check(t, os.WriteFile(keyPath, []byte(apiKey+"\n"), 0o600))
	return srv.URL, caPath, keyPath
}

func startBackground(t *testing.T, ctx context.Context, fn func(context.Context) error) (<-chan struct{}, func() error, func() error) {
	t.Helper()
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = fn(runCtx)
	}()
	stopAndWait := sync.OnceValue(func() error {
		stop()
		<-done
		return runErr
	})
	t.Cleanup(func() {
		if err := stopAndWait(); err != nil && !t.Failed() {
			t.Errorf("background runner exit: %v", err)
		}
	})
	errFn := func() error {
		<-done
		return runErr
	}
	return done, errFn, stopAndWait
}

func awaitSQLOrDone(t *testing.T, ctx context.Context, db *pgx.Conn, done <-chan struct{}, errFn func() error, timeout, interval time.Duration, query string, args ...any) {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	pending := errors.New("condition is still false")
	_, err := backoff.Retry(waitCtx, func() (bool, error) {
		select {
		case <-done:
			if runErr := errFn(); runErr != nil {
				return false, backoff.Permanent(fmt.Errorf("runner exited before condition became true: %w", runErr))
			}
			return false, backoff.Permanent(errors.New("runner exited before condition became true"))
		default:
		}
		var ok bool
		if err := db.QueryRow(waitCtx, query, args...).Scan(&ok); err != nil {
			return false, backoff.Permanent(err)
		}
		if !ok {
			return false, pending
		}
		return true, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(interval)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("waiting for %s: %v", query, err)
	}
}

func runWorkerWithUntil(t *testing.T, ctx context.Context, admin *pgx.Conn, pool *pgxpool.Pool, w *payworker.Worker, cond string, args ...any) {
	t.Helper()
	r := jobs.NewRegistry()
	r.SetStopBudget(payworker.DefaultSoftStop, payworker.DefaultDrain)
	jobs.Register(r, payenqueue.Queue, 2, w)
	done, errFn, stopAndWait := startBackground(t, ctx, func(runCtx context.Context) error {
		return jobs.Run(runCtx, pool, r)
	})
	defer func() {
		err := stopAndWait()
		if !t.Failed() {
			check(t, err)
		}
	}()
	awaitSQLOrDone(t, ctx, admin, done, errFn, 20*time.Second, 20*time.Millisecond, cond, args...)
}

func runWorkerUntil(t *testing.T, ctx context.Context, admin *pgx.Conn, pool *pgxpool.Pool, prov provider.Provider, settleWait time.Duration, cond string, args ...any) {
	t.Helper()
	runWorkerWithUntil(t, ctx, admin, pool, &payworker.Worker{
		Pool:               pool,
		Provider:           prov,
		OnSettledTx:        payworker.RecordFactTx,
		CallTimeout:        2 * time.Second,
		DispatchSettleWait: settleWait,
	}, cond, args...)
}
