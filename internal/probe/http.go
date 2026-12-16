//go:build smoke

package probe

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
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

const Marker = "smoke-sensitive-probe"

type Post struct {
	Body   string
	Media  string
	Status int
	Want   string
}

type response struct {
	status int
	media  string
	body   jsontext.Value
	err    error
}

var client = http.Client{
	Timeout:       3 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func call(ctx context.Context, path string, post Post) response {
	method := http.MethodGet
	if post.Body != "" {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://"+os.Getenv("SMOKE_ADDR")+path, strings.NewReader(post.Body))
	if err != nil {
		return response{err: err}
	}
	if post.Media == "" {
		post.Media = "application/json"
	}
	req.Header.Set("Content-Type", post.Media)
	req.Header.Set("Authorization", "Bearer "+Marker)
	req.Header.Set("Cookie", "session="+Marker)
	res, err := client.Do(req)
	if err != nil {
		return response{err: err}
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 65537))
	if len(body) > 65536 || bytes.Contains(body, []byte(Marker)) || strings.Contains(fmt.Sprint(res.Header), Marker) {
		err = errors.New("oversized response or sensitive marker disclosed")
	}
	media, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type"))
	return response{res.StatusCode, media, body, err}
}

func (r response) check(t *testing.T, status int, want string) {
	t.Helper()
	if r.err != nil || r.status != status {
		t.Fatalf("want HTTP %d, got %d (%v)", status, r.status, r.err)
	}
	if status == http.StatusOK {
		if want == "" {
			return
		}
		expected := jsontext.Value(want)
		if r.media != "application/json" || r.body.Canonicalize() != nil || expected.Canonicalize() != nil || !bytes.Equal(r.body, expected) {
			t.Fatal("unexpected success media type or business response")
		}
		return
	}
	var problem struct {
		Code   string `json:"code"`
		Title  string `json:"title"`
		Status int    `json:"status"`
	}
	if r.media != "application/problem+json" || json.Unmarshal(r.body, &problem, json.RejectUnknownMembers(true)) != nil ||
		problem.Code != want || problem.Status != status || problem.Title == "" || strings.Contains(problem.Title, "127.0.0.1") {
		t.Fatalf("expected public problem %q", want)
	}
}

func readiness(t *testing.T, status int) {
	t.Helper()
	want := ""
	if status == http.StatusServiceUnavailable {
		want = "unavailable"
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		r := call(t.Context(), "/readyz", Post{})
		if r.status == status || time.Now().After(deadline) {
			r.check(t, status, want)
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	call(t.Context(), "/livez", Post{}).check(t, 200, "")
}

func waitClosed(t *testing.T) {
	t.Helper()
	addr := os.Getenv("SMOKE_ADDR")
	deadline := time.Now().Add(2 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if errors.Is(err, syscall.ECONNREFUSED) {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
		if time.Now().After(deadline) {
			t.Fatal("listener stayed open after TERM")
		}
		time.Sleep(10 * time.Millisecond)
	}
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
	switch os.Getenv("SMOKE_MODE") {
	case "healthy":
		readiness(t, 200)
	case "outage":
		readiness(t, 503)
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
		t.Cleanup(server.Stop)
		go server.Serve(listener)
	}
	readiness(t, 200)
	result := make(chan response, 1)
	if register != nil {
		go func() { result <- call(t.Context(), path, post) }()
		select {
		case <-h.entered:
		case <-result:
			t.Fatal("operation completed before reaching controlled peer")
		case <-time.After(3 * time.Second):
			t.Fatal("controlled RPC did not start")
		}
	}
	fmt.Println("SMOKE_TERM")
	readiness(t, 503)
	call(t.Context(), path, post).check(t, 503, "unavailable")
	waitClosed(t)
	if register != nil {
		close(h.release)
		(<-result).check(t, post.Status, post.Want)
	}
}
