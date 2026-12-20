//go:build messaging

package e2e_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/probe"
	"example.com/backend/tests/adoption"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"

	"github.com/jackc/pgx/v5"
)

const (
	draftBody      = `{"productId":"00000000-0000-4000-8000-000000000001","quantity":1,"amountMinor":100,"currency":"USD","offerRevision":7}`
	buyer          = "fixture-buyer"
	auditName      = "audit.order_drafted"
	auditDurable   = "AUDIT_ORDER_DRAFTED"
	untrustedTrace = "4bf92f3577b34da6a3ce929d0e0e4736"
)

type lab struct {
	pg                        *pgtest.Cluster
	broker                    *broker.Server
	root, bin, catalog, calls string
	peer                      *process
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func runGo(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "go", args...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go %v: %v\n%s", args, err, out)
	}
}

func newLab(t *testing.T) *lab {
	t.Helper()
	t.Setenv("GOWORK", "off")
	const module = "example.org/rehearsal"
	l := &lab{root: t.TempDir() + "/product", bin: t.TempDir(), calls: t.TempDir() + "/calls"}
	runGo(t, "../..", "run", "./dev/generator", "new-project", module, l.root, "--outbox", "--inbox", "--idempotency")
	runGo(t, l.root, "run", "./dev/generator", "add-service", "solo", "api")
	adoption.InstallMessaging(t, l.root, module)
	runGo(t, l.root, "mod", "tidy")
	runGo(t, l.root, "build", "-mod=readonly", "-o", l.bin,
		"./services/solo/cmd/solo", "./services/catalog/cmd/catalog",
		"./services/orders/cmd/orders", "./services/orders/cmd/orders-worker",
		"./services/audit/cmd/audit", "./services/audit/cmd/audit-reconcile")
	l.pg = pgtest.Start(t)
	l.pg.Provision(t, l.root, "orders", "app,worker")
	l.pg.Provision(t, l.root, "audit", "worker")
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
	cmd.Dir = l.root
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
	limit := time.Now().Add(30 * time.Second)
	for !condition() {
		if time.Now().After(limit) {
			t.Fatal("timed out waiting for " + description)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (p *process) listening(t *testing.T, addr string) {
	t.Helper()
	await(t, addr, func() bool {
		p.running(t)
		conn, err := net.DialTimeout("tcp4", addr, 100*time.Millisecond)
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
	if p.wait(t) == nil || p.cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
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
	check(t, os.WriteFile(path, data, 0600))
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
		"Peer": map[string]any{"Target": l.catalog, "TimeoutMillis": 400},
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

func (l *lab) startSolo(t *testing.T) string {
	t.Helper()
	addr := freeAddr(t)
	path := config(t, map[string]any{"Profile": "local", "ListenOn": addr, "TimeoutMillis": 1000, "MaxBytes": 4096, "MaxConcurrent": 32})
	p := l.start(t, "solo", nil, "-f", path)
	p.listening(t, addr)
	return addr
}

func (l *lab) admin(t *testing.T, owner string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), l.pg.AdminDSN(owner))
	check(t, err)
	t.Cleanup(func() { conn.Close(context.Background()) })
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
	res, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
	if err != nil {
		return reply{err: err}
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, 4097))
	err = errors.Join(err, res.Body.Close())
	if len(data) > 4096 || bytes.Contains(data, []byte(probe.Marker)) || strings.Contains(fmt.Sprint(res.Header, res.Trailer), probe.Marker) || bytes.Contains(data, []byte(buyer)) {
		return reply{err: errors.New("oversized or sensitive Orders response")}
	}
	return reply{res.StatusCode, string(data), err, res.Header.Get("Traceparent")}
}

func solo(ctx context.Context, address string) reply {
	r := probe.Send(ctx, "http://"+address+"/v1/double", `{"value":5}`, "", 4096)
	return reply{status: r.Status, body: string(r.Body), err: r.Err}
}
