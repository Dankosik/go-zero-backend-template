//go:build foundation

package adoption_test

import (
	"bytes"
	"encoding/json/jsontext"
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
	maths, stop := start(t, bin, "maths", "")
	calc, _ := start(t, bin, "calc", maths)
	solo, _ := start(t, bin, "solo", "")
	awaitStatus(t, calc, http.StatusOK)
	double(t, calc, http.StatusOK)
	stop()
	awaitStatus(t, calc, http.StatusServiceUnavailable)
	double(t, calc, http.StatusServiceUnavailable)
	awaitStatus(t, solo, http.StatusOK)
	double(t, solo, http.StatusOK)
	res, err := client.Post("http://"+solo+"/v1/double", "application/json", strings.NewReader(`{"value":-1}`))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 400 {
		t.Fatalf("expected custom business rule to reject negative inputs, got %d", res.StatusCode)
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

func double(t *testing.T, addr string, want int) {
	t.Helper()
	res, err := client.Post("http://"+addr+"/v1/double", "application/json", strings.NewReader(`{"value":5}`))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	value := jsontext.Value(body)
	if err != nil || res.StatusCode != want || (want == http.StatusOK && (value.Canonicalize() != nil || string(value) != `{"result":10}`)) {
		t.Fatalf("%s /v1/double: want HTTP %d, got %s %s: %v", addr, want, res.Status, body, err)
	}
}
