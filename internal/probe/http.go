//go:build smoke

package probe

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type Post struct {
	Body        string
	Media       string
	Status      int
	Want        string
	WaitForPeer bool
}

func call(ctx context.Context, path string, post Post) HTTPResult {
	return Send(ctx, "http://"+os.Getenv("SMOKE_ADDR")+path, post.Body, post.Media, 65536)
}

func (r HTTPResult) check(t *testing.T, status int, want string) {
	t.Helper()
	if r.Err != nil || r.Status != status {
		t.Fatalf("want HTTP %d, got %d (%T)", status, r.Status, r.Err)
	}
	if status == http.StatusOK {
		if want == "" {
			return
		}
		expected := jsontext.Value(want)
		if r.Media != "application/json" || r.Body.Canonicalize() != nil || expected.Canonicalize() != nil || !bytes.Equal(r.Body, expected) {
			t.Fatal("unexpected success media type or business response")
		}
		return
	}
	var problem struct {
		Code   string `json:"code"`
		Title  string `json:"title"`
		Status int    `json:"status"`
	}
	if r.Media != "application/problem+json" || json.Unmarshal(r.Body, &problem, json.RejectUnknownMembers(true)) != nil ||
		problem.Code != want || problem.Status != status || problem.Title == "" || strings.Contains(problem.Title, "127.0.0.1") {
		t.Fatalf("expected public problem %q", want)
	}
}

func (post Post) retryPeer(t *testing.T, ctx context.Context, result HTTPResult) bool {
	t.Helper()
	if !post.WaitForPeer || post.Status != http.StatusOK || result.Status != http.StatusServiceUnavailable {
		return false
	}
	result.check(t, http.StatusServiceUnavailable, "unavailable")
	select {
	case <-ctx.Done():
		t.Fatal("RPC peer did not become ready before the probe deadline")
		return false
	case <-time.After(100 * time.Millisecond):
		return true
	}
}

func readiness(t *testing.T, status int) {
	t.Helper()
	want := ""
	if status == http.StatusServiceUnavailable {
		want = "unavailable"
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	WaitReady(ctx, "http://"+os.Getenv("SMOKE_ADDR"), status, 65536).check(t, status, want)
	call(t.Context(), "/livez", Post{}).check(t, 200, "")
}

type Hold struct {
	entered chan struct{}
	release chan struct{}
}

func (h *Hold) Wait(ctx context.Context) error {
	select {
	case h.entered <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-h.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type Register func(*grpc.Server, *Hold)

func HTTP(t *testing.T, path string, healthy, outage []Post, register Register) {
	t.Helper()
	httpProbe(t, path, healthy, outage, register, http.StatusServiceUnavailable)
}

func HTTPWithLocalReplay(t *testing.T, path string, healthy, outage []Post, register Register) {
	t.Helper()
	httpProbe(t, path, healthy, outage, register, http.StatusOK)
}

func httpProbe(t *testing.T, path string, healthy, outage []Post, register Register, outageReadiness int) {
	t.Helper()
	mode := os.Getenv("SMOKE_MODE")
	switch mode {
	case "healthy":
		readiness(t, 200)
	case "outage":
		readiness(t, outageReadiness)
		healthy = outage
	case "drain":
		if len(healthy) == 0 {
			t.Fatal("no operation to drain")
		}
		drain(t, path, healthy[0], register)
		return
	default:
		t.Fatal("expected healthy, outage or drain")
	}
	if len(healthy) == 0 {
		t.Fatal("no operations to check")
	}
	if mode == "healthy" && healthy[0].WaitForPeer {
		post := healthy[0]
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		r := call(ctx, path, post)
		for post.retryPeer(t, ctx, r) {
			r = call(ctx, path, post)
		}
		r.check(t, post.Status, post.Want)
		healthy = healthy[1:]
	}
	for _, post := range healthy {
		call(t.Context(), path, post).check(t, post.Status, post.Want)
	}
}

func drain(t *testing.T, path string, post Post, register Register) {
	h := &Hold{entered: make(chan struct{}), release: make(chan struct{})}
	if peer := os.Getenv("SMOKE_PEER"); peer != "" {
		listener, err := net.Listen("tcp", peer)
		if err != nil {
			t.Fatal(err)
		}
		server := grpc.NewServer()
		healthpb.RegisterHealthServer(server, health.NewServer())
		if register != nil {
			register(server, h)
		}
		stopped := make(chan error, 1)
		go func() { stopped <- server.Serve(listener) }()
		t.Cleanup(func() {
			server.Stop()
			select {
			case err := <-stopped:
				if err != nil {
					t.Error("controlled peer did not serve through shutdown")
				}
			case <-time.After(2 * time.Second):
				t.Error("controlled peer did not stop")
			}
		})
	}
	readiness(t, 200)
	result := make(chan HTTPResult, 1)
	if register != nil {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
	connect:
		for {
			go func() { result <- call(t.Context(), path, post) }()
			select {
			case <-h.entered:
				break connect
			case r := <-result:
				if !post.retryPeer(t, ctx, r) {
					t.Fatal("operation completed before reaching controlled peer")
				}
			case <-ctx.Done():
				t.Fatal("controlled RPC did not start")
			}
		}
	}
	fmt.Println("SMOKE_TERM")
	readiness(t, 503)
	call(t.Context(), path, post).check(t, 503, "unavailable")
	fmt.Println("SMOKE_WAIT_CLOSED")
	WaitClosed(t, os.Getenv("SMOKE_ADDR"), 2*time.Second)
	if register != nil {
		fmt.Println("SMOKE_FINISH_REQUEST")
		close(h.release)
		(<-result).check(t, post.Status, post.Want)
	}
}
