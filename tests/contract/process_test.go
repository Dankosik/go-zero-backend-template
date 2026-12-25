package contract_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/probe"
)

const (
	marker     = probe.Marker
	peerBudget = 1850 * time.Millisecond
)

func build(t *testing.T, name string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), name)
	root := "./examples/rpc/"
	if name == "standalone" {
		root = "./examples/"
	}
	cmd := exec.CommandContext(t.Context(), "go", "build", "-o", bin, root+name+"/cmd/"+name)
	cmd.Dir = "../.."
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v\n%s", name, err, output)
	}
	return bin
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func address(t *testing.T) string {
	t.Helper()
	l := listen(t)
	defer l.Close()
	return l.Addr().String()
}

type process struct {
	name     string
	proc     *probe.Process
	signaled bool
	checked  sync.Once
}

func startProcess(t *testing.T, cfg probe.ProcessConfig, name string, args ...string) *process {
	t.Helper()
	if cfg.WaitDelay == 0 {
		cfg.WaitDelay = 5 * time.Second
	}
	return &process{
		name: name,
		proc: probe.StartProcess(t, cfg, name, args...),
	}
}

func configYAML(profile, addr, peer string) []byte {
	config := fmt.Sprintf("Profile: %s\nListenOn: %s\nTimeoutMillis: 2000\nMaxBytes: 4096\nMaxConcurrent: 1\n", profile, addr)
	if peer != "" {
		config += fmt.Sprintf("Peers:\n  Rates:\n    Target: %s\n    TimeoutMillis: %d\n", peer, peerBudget.Milliseconds())
	}
	return []byte(config)
}

func checkStandaloneBind(t *testing.T, bin string) {
	t.Helper()
	l := listen(t)
	defer l.Close()
	addr := l.Addr().String()
	file := filepath.Join(t.TempDir(), marker+".yaml")
	if err := os.WriteFile(file, configYAML("local", addr, ""), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "-f", file)
	out, err := cmd.CombinedOutput()
	exitErr, ok := errors.AsType[*exec.ExitError](err)
	if ctx.Err() != nil || !ok || exitErr.ExitCode() != 1 || !bytes.Contains(out, []byte("standalone listen_failed")) ||
		bytes.Contains(out, []byte(addr)) || bytes.Contains(out, []byte(marker)) {
		t.Fatal("missing or unsafe standalone bind error")
	}
}

func checkInvalidStartup(t *testing.T, bin string) {
	t.Run("namedPipe", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), marker+".yaml")
		if err := syscall.Mkfifo(path, 0o600); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, bin, "-f", path)
		out, err := cmd.CombinedOutput()
		exitErr, ok := errors.AsType[*exec.ExitError](err)
		if ctx.Err() != nil || !ok || exitErr.ExitCode() != 1 || bytes.Contains(out, []byte(marker)) {
			t.Fatalf("configuration pipe did not fail safely before startup: %v", err)
		}
	})
	t.Run("invalidConfig", func(t *testing.T) {
		addr, target := address(t), address(t)
		path := filepath.Join(t.TempDir(), marker+".yaml")
		if err := os.WriteFile(path, configYAML(marker, addr, target), 0o600); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, bin, "-f", path)
		cmd.Env = []string{}
		output, err := cmd.CombinedOutput()
		exitErr, ok := errors.AsType[*exec.ExitError](err)
		if ctx.Err() != nil || !ok || exitErr.ExitCode() != 1 {
			t.Fatalf("want startup refusal with status 1, got %v (context: %v)", err, ctx.Err())
		}
		logs := string(output)
		if strings.TrimSpace(logs) == "" || strings.Contains(logs, marker) || strings.Contains(logs, addr) || strings.Contains(logs, target) {
			t.Error("startup diagnostic missing or disclosed private configuration")
		}
	})
}

func start(t *testing.T, bin, addr, peer string) *process {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "local.yaml")
	if err := os.WriteFile(path, configYAML("local", addr, peer), 0o600); err != nil {
		t.Fatal(err)
	}
	p := startProcess(t, probe.ProcessConfig{
		Dir:       dir,
		Env:       []string{},
		WaitDelay: 5 * time.Second,
	}, bin, "-f", path)
	t.Cleanup(func() {
		p.wait(t)
		logs := p.logs()
		if strings.Contains(logs, marker) || strings.Contains(logs, "amount_cents") || strings.Contains(logs, "priority") {
			t.Errorf("%s logged private request data", bin)
		}
		if t.Failed() {
			t.Logf("%s output:\n%s", bin, logs)
		}
	})
	return p
}

func (p *process) logs() string {
	return p.proc.Output()
}

func (p *process) signal(t *testing.T) {
	t.Helper()
	p.signaled = true
	if err := p.proc.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("signal %s: %v", p.name, err)
	}
}

func (p *process) wait(t *testing.T) {
	t.Helper()
	p.checked.Do(func() {
		if p.signaled {
			waitCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
			defer cancel()
			if err := p.proc.WaitContext(waitCtx); err != nil {
				_ = p.proc.Stop()
				t.Errorf("%s failed to exit cleanly within 5s: %v", p.name, err)
			}
			return
		}
		if err := p.proc.Stop(); err != nil {
			t.Errorf("%s failed to exit cleanly within 5s: %v", p.name, err)
		}
	})
}

func (p *process) span(t *testing.T, trace string) string {
	t.Helper()
	for line := range bytes.Lines([]byte(p.logs())) {
		var entry struct {
			Trace string `json:"trace_id"`
			Span  string `json:"span_id"`
		}
		if json.Unmarshal(line, &entry) == nil && entry.Trace == trace && len(entry.Span) == 16 {
			return entry.Span
		}
	}
	t.Fatalf("%s missing trace %s with span", p.name, trace)
	return ""
}

func request(t *testing.T, addr, method, path, body string) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, "http://"+addr+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	probe.Mark(req)
	req.Header.Set("Idempotency-Key", marker)
	return req
}

type response struct {
	probe.HTTPResult
}

func send(req *http.Request) response {
	return response{probe.Send(req, 65536)}
}

func (r response) check(t *testing.T, status int, want string) {
	t.Helper()
	if r.Err != nil || r.Status != status {
		t.Fatalf("want HTTP %d, got %d %s: %v", status, r.Status, r.Body, r.Err)
	}
	if status == http.StatusOK {
		expected := jsontext.Value(want)
		if r.Media != "application/json" || r.Body.Canonicalize() != nil || expected.Canonicalize() != nil || !bytes.Equal(r.Body, expected) {
			t.Fatalf("want JSON %s, got %s %s", want, r.Media, r.Body)
		}
		return
	}
	var problem struct {
		Code   string `json:"code"`
		Status int    `json:"status"`
		Title  string `json:"title"`
	}
	err := json.Unmarshal(r.Body, &problem, json.RejectUnknownMembers(true))
	if r.Media != "application/problem+json" || err != nil || problem.Code != want || problem.Status != status ||
		problem.Title == "" || strings.Contains(problem.Title, marker) || strings.Contains(problem.Title, "127.0.0.1") {
		t.Fatalf("want public problem %q, got %s %s: %v", want, r.Media, r.Body, err)
	}
}

func awaitReady(t *testing.T, addr string, status int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	r := response{probe.WaitReady(ctx, "http://"+addr, status, 65536)}
	if r.Err != nil || r.Status != status {
		t.Fatalf("%s readiness want %d, got %d %s: %v", addr, status, r.Status, r.Body, r.Err)
	}
	if status == http.StatusServiceUnavailable {
		r.check(t, status, "unavailable")
	}
	if live := probe.Get(t.Context(), "http://"+addr+"/livez", 65536); live.Err != nil || live.Status != http.StatusOK {
		t.Fatalf("%s liveness want 200, got %d: %v", addr, live.Status, live.Err)
	}
}
