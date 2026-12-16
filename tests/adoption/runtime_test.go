//go:build foundation

package adoption_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"net"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func exercise(t *testing.T, bin string) {
	exerciseWorker(t, bin)
	b2b, stop := start(t, bin, "b2b", "")
	calc, _ := start(t, bin, "calc", b2b)
	solo, _ := start(t, bin, "solo", "")
	awaitStatus(t, calc, http.StatusOK)
	operation(t, calc, "double", http.StatusOK, `{"result":10}`)
	stop()
	awaitStatus(t, calc, http.StatusServiceUnavailable)
	operation(t, calc, "double", http.StatusServiceUnavailable, "")
	awaitStatus(t, solo, http.StatusOK)
	operation(t, solo, "double", http.StatusOK, `{"result":10}`)
	operation(t, solo, "repeat", http.StatusOK, `{"result":5}`)
	res, err := client.Post("http://"+solo+"/v1/double", "application/json", strings.NewReader(`{"value":-1}`))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 400 {
		t.Fatalf("expected custom business rule to reject negative inputs, got %d", res.StatusCode)
	}
}

func exerciseWorker(t *testing.T, bin string) {
	t.Helper()
	write(t, bin, "pulse.yaml", "Profile: local\nIntervalMillis: 100\n")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, filepath.Join(bin, "pulse"), "-f", "pulse.yaml")
	cmd.Dir = bin
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	lines := bufio.NewScanner(out)
	ticks, stopped := 0, false
	for lines.Scan() {
		var line struct {
			Content string `json:"content"`
		}
		if err := json.Unmarshal(lines.Bytes(), &line); err != nil {
			continue
		}
		switch line.Content {
		case "worker tick":
			ticks++
			if ticks == 2 {
				if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
					t.Errorf("signal worker: %v", err)
				}
			}
		case "worker stopped":
			stopped = ticks >= 2
		}
	}
	if err := cmd.Wait(); err != nil || lines.Err() != nil || !stopped {
		t.Fatalf("worker ticks=%d stopped=%t exit=%v logs=%v stderr=%s", ticks, stopped, err, lines.Err(), stderr.String())
	}
}

func start(t *testing.T, bin, name, peer string) (string, func()) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	config := fmt.Sprintf("Profile: local\nListenOn: %s\nTimeoutMillis: 1000\nMaxBytes: 4096\nMaxConcurrent: 32\n", addr)
	if peer != "" {
		config += fmt.Sprintf("Peer:\n  Target: %s\n  TimeoutMillis: 400\n", peer)
	}
	write(t, bin, name+".yaml", config)
	cmd := exec.Command(filepath.Join(bin, name), "-f", name+".yaml")
	cmd.Dir = bin
	var logs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &logs, &logs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	stop := sync.OnceFunc(func() {
		limit := time.AfterFunc(5*time.Second, func() { cmd.Process.Kill() })
		defer limit.Stop()
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Errorf("stop %s: %v", name, err)
		}
		if err := cmd.Wait(); err != nil {
			t.Errorf("%s failed to shut down cleanly within five seconds: %v", name, err)
		}
		if t.Failed() {
			t.Logf("%s output:\n%s", name, logs.String())
		}
	})
	t.Cleanup(stop)
	return addr, stop
}

var client = http.Client{Timeout: 2 * time.Second}

func awaitStatus(t *testing.T, addr string, want int) {
	t.Helper()
	until := time.Now().Add(10 * time.Second)
	for {
		res, err := client.Get("http://" + addr + "/readyz")
		if err == nil {
			res.Body.Close()
			if res.StatusCode == want {
				return
			}
			err = fmt.Errorf("got %s", res.Status)
		}
		if time.Now().After(until) {
			t.Fatalf("%s /readyz: want %d: %v", addr, want, err)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func operation(t *testing.T, addr, name string, want int, response string) {
	t.Helper()
	res, err := client.Post("http://"+addr+"/v1/"+name, "application/json", strings.NewReader(`{"value":5}`))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	value := jsontext.Value(body)
	if err != nil || res.StatusCode != want || (want == http.StatusOK && (value.Canonicalize() != nil || string(value) != response)) {
		t.Fatalf("%s /v1/%s: want HTTP %d, got %s %s: %v", addr, name, want, res.Status, body, err)
	}
}
