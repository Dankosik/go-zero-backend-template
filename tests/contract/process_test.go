package contract_test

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
	"syscall"
	"testing"
	"time"
)

const (
	marker     = "foundation-sensitive-probe"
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
	cmd      *exec.Cmd
	logs     bytes.Buffer
	signaled bool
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
	if err == nil || ctx.Err() != nil || cmd.ProcessState.ExitCode() != 1 || !bytes.Contains(out, []byte("standalone listen_failed")) ||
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
		if err == nil || ctx.Err() != nil || cmd.ProcessState.ExitCode() != 1 || bytes.Contains(out, []byte(marker)) {
			t.Fatalf("configuration pipe did not fail safely before startup: %v", err)
		}
	})
	peer := listen(t)
	addr, target := address(t), peer.Addr().String()
	peer.Close()
	valid := string(configYAML("local", addr, target))
	alternate := "{Target: 127.0.0.1:8083, TimeoutMillis: 400}\n"
	for _, tc := range []struct {
		name string
		yaml []byte
	}{
		{"nonlocalProfile", configYAML(marker, addr, target)},
		{"wildcardListener", configYAML("local", "0.0.0.0"+strings.TrimPrefix(addr, "127.0.0.1"), target)},
		{"nonlocalPeer", configYAML("local", addr, "peer.internal:8443")},
		{"selfTarget", configYAML("local", addr, addr)},
		{"missingPeer", configYAML("local", addr, "")},
		{"singularPeer", []byte(string(configYAML("local", addr, "")) + "Peer: " + alternate)},
		{"unknownPeer", []byte(valid + "  Catalog: " + alternate)},
		{"duplicatePeer", []byte(valid + "  Rates: " + alternate)},
		{"duplicatePeerCase", []byte(valid + "  rates: " + alternate)},
		{"duplicateTargetCase", []byte(valid + "    target: 127.0.0.1:8083\n")},
		{"invalidLimit", []byte(strings.Replace(valid, "MaxBytes: 4096", "MaxBytes: 0", 1))},
		{"unknown", []byte(valid + "Unexpected: " + marker + "\n")},
		{"unknownNested", []byte(valid + "    Unexpected: " + marker + "\n")},
		{"duplicate", []byte(valid + "MaxBytes: 512\n")},
		{"duplicateNestedCase", []byte(valid + "    timeoutmillis: 400\n")},
		{"secondDocument", []byte(valid + "---\n" + valid)},
		{"malformed", []byte("Profile: [" + marker)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), marker+".yaml")
			if err := os.WriteFile(path, tc.yaml, 0o600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, bin, "-f", path)
			cmd.Env = []string{}
			output, err := cmd.CombinedOutput()
			if ctx.Err() != nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 1 {
				t.Fatalf("want startup refusal with status 1, got %v (context: %v)", err, ctx.Err())
			}
			logs := string(output)
			if strings.TrimSpace(logs) == "" || strings.Contains(logs, marker) || strings.Contains(logs, addr) || strings.Contains(logs, target) || strings.Contains(logs, "0.0.0.0") {
				t.Error("startup diagnostic missing or disclosed private configuration")
			}
		})
	}
	start(t, bin, addr, target)
	awaitReady(t, addr, http.StatusServiceUnavailable)
}

func start(t *testing.T, bin, addr, peer string) *process {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "local.yaml")
	if err := os.WriteFile(path, configYAML("local", addr, peer), 0o600); err != nil {
		t.Fatal(err)
	}
	p := &process{cmd: exec.Command(bin, "-f", path)}
	p.cmd.Dir = dir
	p.cmd.Env = []string{}
	p.cmd.Stdout, p.cmd.Stderr = &p.logs, &p.logs
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		p.wait(t)
		logs := p.logs.String()
		if strings.Contains(logs, marker) || strings.Contains(logs, "amount_cents") || strings.Contains(logs, "priority") {
			t.Errorf("%s logged private request data", bin)
		}
		if t.Failed() {
			t.Logf("%s output:\n%s", bin, logs)
		}
	})
	return p
}

func (p *process) signal(t *testing.T) {
	t.Helper()
	p.signaled = true
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Errorf("terminate %s: %v", p.cmd.Path, err)
	}
}

func (p *process) wait(t *testing.T) {
	t.Helper()
	if p.cmd.ProcessState != nil {
		return
	}
	if !p.signaled {
		p.signal(t)
	}
	guard := time.AfterFunc(5*time.Second, func() { p.cmd.Process.Kill() })
	defer guard.Stop()
	if err := p.cmd.Wait(); err != nil {
		t.Errorf("%s failed to exit cleanly within 5s: %v", p.cmd.Path, err)
	}
}

func (p *process) span(t *testing.T, trace string) string {
	t.Helper()
	for line := range bytes.Lines(p.logs.Bytes()) {
		var entry struct {
			Trace string `json:"trace"`
			Span  string `json:"span"`
		}
		if json.Unmarshal(line, &entry) == nil && entry.Trace == trace && len(entry.Span) == 16 {
			return entry.Span
		}
	}
	t.Fatalf("%s missing trace %s with span", p.cmd.Path, trace)
	return ""
}

var client = http.Client{Timeout: 3 * time.Second}

func request(t *testing.T, addr, method, path, body string) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, "http://"+addr+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+marker)
	req.Header.Set("Cookie", "session="+marker)
	req.Header.Set("Idempotency-Key", marker)
	return req
}

type response struct {
	status      int
	media       string
	body        jsontext.Value
	err         error
	traceparent string
}

func send(req *http.Request) response {
	res, err := client.Do(req)
	if err != nil {
		return response{err: err}
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	media, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if strings.Contains(fmt.Sprint(res.Header), marker) {
		err = errors.New("private marker in response headers")
	}
	return response{res.StatusCode, media, body, err, res.Header.Get("Traceparent")}
}

func (r response) check(t *testing.T, status int, want string) {
	t.Helper()
	if r.err != nil || r.status != status {
		t.Fatalf("want HTTP %d, got %d %s: %v", status, r.status, r.body, r.err)
	}
	if status == http.StatusOK {
		expected := jsontext.Value(want)
		if r.media != "application/json" || r.body.Canonicalize() != nil || expected.Canonicalize() != nil || !bytes.Equal(r.body, expected) {
			t.Fatalf("want JSON %s, got %s %s", want, r.media, r.body)
		}
		return
	}
	var problem struct {
		Code   string `json:"code"`
		Status int    `json:"status"`
		Title  string `json:"title"`
	}
	err := json.Unmarshal(r.body, &problem, json.RejectUnknownMembers(true))
	if r.media != "application/problem+json" || err != nil || problem.Code != want || problem.Status != status ||
		problem.Title == "" || strings.Contains(problem.Title, marker) || strings.Contains(problem.Title, "127.0.0.1") {
		t.Fatalf("want public problem %q, got %s %s: %v", want, r.media, r.body, err)
	}
}

func awaitReady(t *testing.T, addr string, status int) {
	t.Helper()
	until := time.Now().Add(10 * time.Second)
	for {
		r := send(request(t, addr, "GET", "/readyz", ""))
		if r.err == nil && r.status == status {
			if status == http.StatusServiceUnavailable {
				r.check(t, status, "unavailable")
			}
			if live := send(request(t, addr, "GET", "/livez", "")); live.err != nil || live.status != http.StatusOK {
				t.Fatalf("%s liveness want 200, got %d: %v", addr, live.status, live.err)
			}
			return
		}
		if time.Now().After(until) {
			t.Fatalf("%s readiness want %d, got %d %s: %v", addr, status, r.status, r.body, r.err)
		}
		time.Sleep(25 * time.Millisecond)
	}
}
