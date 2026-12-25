//go:build integration

package e2e_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

const (
	shopRoot       = "../../examples/messaging"
	draftBody      = `{"productId":"00000000-0000-4000-8000-000000000001","quantity":1,"amountMinor":100,"currency":"USD","offerRevision":7}`
	buyer          = "fixture-buyer"
	auditName      = "audit.order_drafted"
	auditDurable   = "AUDIT_ORDER_DRAFTED"
	untrustedTrace = "4bf92f3577b34da6a3ce929d0e0e4736"
)

type lab struct {
	pg                  *pgtest.Cluster
	broker              *broker.Server
	bin, catalog, calls string
	peer                *process
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type commandBuild struct {
	once sync.Once
	dir  string
	err  error
}

var (
	commandBuildsMu sync.Mutex
	commandBuilds   = map[string]*commandBuild{}
)

func TestMain(m *testing.M) {
	code := m.Run()
	commandBuildsMu.Lock()
	for _, entry := range commandBuilds {
		if entry.dir != "" {
			_ = os.RemoveAll(entry.dir)
		}
	}
	commandBuildsMu.Unlock()
	os.Exit(code)
}

func compileCommands(packages []string) (string, error) {
	dir, err := os.MkdirTemp("", "e2e-bin-*")
	if err != nil {
		return "", err
	}
	args := append([]string{"build", "-mod=readonly", "-tags=integration", "-o", dir}, packages...)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Env = append(os.Environ(), "GOWORK=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		return dir, fmt.Errorf("go %v: %w\n%s", args, err, out)
	}
	return dir, nil
}

func buildCommands(t *testing.T, packages ...string) string {
	t.Helper()
	key := strings.Join(packages, "\x00")
	commandBuildsMu.Lock()
	entry, ok := commandBuilds[key]
	if !ok {
		entry = &commandBuild{}
		commandBuilds[key] = entry
	}
	commandBuildsMu.Unlock()

	entry.once.Do(func() {
		entry.dir, entry.err = compileCommands(packages)
	})
	if entry.err != nil {
		t.Fatal(entry.err)
	}
	return entry.dir
}

func newLab(t *testing.T) *lab {
	t.Helper()
	bin := buildCommands(t, "../../examples/standalone/cmd/standalone", shopRoot+"/integration/cmd/catalog",
		shopRoot+"/orders/integration/cmd/orders", shopRoot+"/orders/integration/cmd/orders-worker",
		shopRoot+"/audit/cmd/audit", shopRoot+"/audit/cmd/audit-reconcile")
	l := &lab{bin: bin, calls: t.TempDir() + "/calls"}
	l.pg = pgtest.Start(t)
	l.pg.Provision(t, shopRoot+"/orders", "orders", "app,worker")
	l.pg.Provision(t, shopRoot+"/audit", "audit", "worker")
	l.broker = broker.Start(t)
	l.catalog = freeAddr(t)
	l.peer = l.start(t, "catalog", map[string]string{"CATALOG_ADDR": l.catalog, "CATALOG_CALLS": l.calls})
	l.peer.listening(t, l.catalog)
	return l
}

func freeAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	defer listener.Close()
	return listener.Addr().String()
}

type process struct {
	cmd  *exec.Cmd
	log  string
	done chan struct{}
	err  error
}

func (l *lab) start(t *testing.T, name string, env map[string]string, args ...string) *process {
	t.Helper()
	cmd := exec.Command(filepath.Join(l.bin, name), args...)
	cmd.Dir = t.TempDir()
	cmd.Env = []string{"HOME=" + t.TempDir()}
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	f, err := os.CreateTemp(t.TempDir(), "log")
	check(t, err)
	defer f.Close()
	cmd.Stdout, cmd.Stderr = f, f
	check(t, cmd.Start())
	p := &process{cmd: cmd, log: f.Name(), done: make(chan struct{})}
	go func() { p.err = cmd.Wait(); close(p.done) }()
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			_ = cmd.Process.Kill()
			<-p.done
		}
		out, err := os.ReadFile(p.log)
		if err != nil || bytes.Contains(out, []byte(probe.Marker)) || bytes.Contains(out, []byte(buyer)) {
			t.Errorf("%s output unavailable or disclosed sensitive data", name)
		}
	})
	return p
}

func (p *process) output(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(p.log)
	check(t, err)
	if bytes.Contains(data, []byte(probe.Marker)) || bytes.Contains(data, []byte(buyer)) {
		t.Fatal("sensitive process output")
	}
	return string(data)
}

func (p *process) running(t *testing.T) {
	t.Helper()
	select {
	case <-p.done:
		t.Fatalf("%s exited unexpectedly: %v\n%s", filepath.Base(p.cmd.Path), p.err, p.output(t))
	default:
	}
}

func await(t *testing.T, description string, condition func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	pending := errors.New("condition is still false")
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		if condition() {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatal("timed out waiting for " + description)
	}
}

func (p *process) listening(t *testing.T, addr string) {
	t.Helper()
	await(t, addr, func() bool {
		p.running(t)
		conn, err := (&net.Dialer{Timeout: 100 * time.Millisecond}).DialContext(t.Context(), "tcp4", addr)
		if err != nil {
			return false
		}
		conn.Close()
		return true
	})
}

func (p *process) await(t *testing.T, marker string) {
	t.Helper()
	await(t, marker, func() bool {
		if strings.Contains(p.output(t), marker) {
			return true
		}
		p.running(t)
		return false
	})
}

func (p *process) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-p.done:
		return p.err
	case <-time.After(6 * time.Second):
		t.Fatalf("%s did not exit within budget", filepath.Base(p.cmd.Path))
		return nil
	}
}

func (p *process) kill(t *testing.T) {
	t.Helper()
	check(t, p.cmd.Process.Kill())
	err := p.wait(t)
	exitErr, ok := errors.AsType[*exec.ExitError](err)
	if !ok {
		t.Fatalf("expected process death by SIGKILL, got %v", err)
	}
	if status, ok := exitErr.Sys().(syscall.WaitStatus); !ok || status.Signal() != syscall.SIGKILL {
		t.Fatal("expected process death by SIGKILL")
	}
}

func (p *process) stop(t *testing.T) {
	t.Helper()
	check(t, p.cmd.Process.Signal(syscall.SIGTERM))
	check(t, p.wait(t))
}

func config(t *testing.T, fields map[string]any) string {
	t.Helper()
	path := t.TempDir() + "/config.yaml"
	data, err := json.Marshal(fields)
	check(t, err)
	check(t, os.WriteFile(path, data, 0o600))
	return path
}

func (l *lab) startOrders(t *testing.T, cfg postgres.Config, env map[string]string) (string, *process) {
	t.Helper()
	addr := freeAddr(t)
	p := l.start(t, "orders", env, "-f", l.ordersConfig(t, cfg, addr))
	p.listening(t, addr)
	return addr, p
}

func (l *lab) ordersConfig(t *testing.T, cfg postgres.Config, addr string) string {
	t.Helper()
	return config(t, map[string]any{
		"Postgres": cfg, "Profile": "local", "ListenOn": addr, "TimeoutMillis": 1800,
		"MaxConcurrent": 32, "MaxBytes": 4096,
		"Peers": map[string]any{"Catalog": map[string]any{"Target": l.catalog, "TimeoutMillis": 400}},
	})
}

func (l *lab) startRelay(t *testing.T, env map[string]string) *process {
	t.Helper()
	path := config(t, map[string]any{"Postgres": l.pg.Config("orders_worker"), "JetStream": l.broker.Config(broker.Publisher)})
	return l.start(t, "orders-worker", env, "-f", path)
}

func (l *lab) auditConfig(t *testing.T, cfg postgres.Config, role string) string {
	t.Helper()
	name, durable := auditName, auditDurable
	if role == broker.Secondary {
		name, durable = "second.order_drafted", "SECOND_ORDER_DRAFTED"
	}
	return config(t, map[string]any{"Postgres": cfg, "JetStream": l.broker.Config(role), "LogicalConsumer": name, "Durable": durable, "Generation": "g1"})
}

func (l *lab) startStandalone(t *testing.T) string {
	t.Helper()
	addr := freeAddr(t)
	path := config(t, map[string]any{"Profile": "local", "ListenOn": addr, "TimeoutMillis": 1000, "MaxBytes": 4096, "MaxConcurrent": 32})
	p := l.start(t, "standalone", nil, "-f", path)
	p.listening(t, addr)
	return addr
}

func (l *lab) admin(t *testing.T, owner string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), l.pg.AdminDSN(owner))
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = conn.Close(cleanCtx)
	})
	return conn
}

type reply struct {
	status      int
	body        string
	err         error
	traceparent string
}

func (r reply) expect(t *testing.T, status int, contains string) {
	t.Helper()
	if r.err != nil || r.status != status || !strings.Contains(r.body, contains) {
		t.Fatalf("expected HTTP %d containing %q, got %d: %s (%v)", status, contains, r.status, r.body, r.err)
	}
}

func request(ctx context.Context, address, key, body string) reply {
	return requestAs(ctx, address, key, body, buyer)
}

func requestAs(ctx context.Context, address, key, body, token string) reply {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+"/v1/drafts", strings.NewReader(body))
	if err != nil {
		return reply{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Cookie", "secret="+probe.Marker)
	req.Header.Set("Traceparent", "00-"+untrustedTrace+"-00f067aa0ba902b7-01")
	req.Header.Set("Tracestate", "test="+probe.Marker)
	req.Header.Set("Baggage", "test="+probe.Marker)
	req.Header.Set("Idempotency-Key", strconv.Quote(key))
	res := probe.Send(req, 4096)
	if bytes.Contains(res.Body, []byte(buyer)) {
		return reply{err: errors.New("sensitive Orders response")}
	}
	return reply{res.Status, string(res.Body), res.Err, res.Header.Get("Traceparent")}
}

func standalone(ctx context.Context, address string) reply {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+"/v1/double", strings.NewReader(`{"value":5}`))
	if err != nil {
		return reply{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	probe.Mark(req)
	r := probe.Send(req, 4096)
	return reply{status: r.Status, body: string(r.Body), err: r.Err}
}
