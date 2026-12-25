package probe

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type Post struct {
	Path         string
	Body         string
	Media        string
	Status       int
	Want         string
	WaitForPeers string
}

func call(ctx context.Context, post Post) HTTPResult {
	return callWith(ctx, &client, post)
}

func callWith(ctx context.Context, hc *http.Client, post Post) HTTPResult {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+os.Getenv("SMOKE_ADDR")+post.Path, strings.NewReader(post.Body))
	if err != nil {
		return HTTPResult{Err: err}
	}
	req.Header.Set("Content-Type", cmp.Or(post.Media, "application/json"))
	Mark(req)
	return SendWith(hc, req, 65536)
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

func readiness(t *testing.T, status int) {
	t.Helper()
	want := ""
	if status == http.StatusServiceUnavailable {
		want = "unavailable"
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	WaitReady(ctx, "http://"+os.Getenv("SMOKE_ADDR"), status, 65536).check(t, status, want)
	Get(t.Context(), "http://"+os.Getenv("SMOKE_ADDR")+"/livez", 65536).check(t, 200, "")
}

type Hold struct {
	armed       chan struct{}
	entered     chan struct{}
	enteredOnce sync.Once
	release     chan struct{}
}

func (h *Hold) Wait(ctx context.Context) error {
	select {
	case <-h.armed:
	default:
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	h.enteredOnce.Do(func() { close(h.entered) })
	select {
	case <-h.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type Dependency struct {
	Ready    int
	Outage   []Post
	Register func(*grpc.Server, *Hold)
}

func PeerAddresses(t *testing.T) map[string]string {
	t.Helper()
	var peers map[string]string
	if json.Unmarshal([]byte(os.Getenv("SMOKE_PEERS")), &peers) != nil || peers == nil {
		t.Fatal("expected a map of smoke peer addresses")
	}
	return peers
}

func HTTP(t *testing.T, healthy []Post, deps map[string]Dependency) {
	t.Helper()
	peers := PeerAddresses(t)
	if len(deps) != len(peers) || len(healthy) == 0 {
		t.Fatal("expected healthy operations and one policy per planned peer")
	}
	for id := range deps {
		if peers[id] == "" {
			t.Fatalf("missing address for %s", id)
		}
	}
	mode := os.Getenv("SMOKE_MODE")
	switch mode {
	case "healthy":
		readiness(t, 200)
		waitForPeers(t, healthy[0])
	case "outage":
		dep := deps[os.Getenv("SMOKE_OUTAGE")]
		if len(dep.Outage) == 0 || dep.Ready != 200 && dep.Ready != 503 {
			t.Fatal("expected a known outage, readiness status and operations")
		}
		readiness(t, dep.Ready)
		healthy = dep.Outage
	case "drain":
		drain(t, healthy[0], peers, deps)
		return
	default:
		t.Fatal("expected healthy, outage or drain")
	}
	for _, post := range healthy {
		call(t.Context(), post).check(t, post.Status, post.Want)
	}
}

func waitForPeers(t *testing.T, post Post) {
	t.Helper()
	if post.WaitForPeers == "" {
		return
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pending := errors.New("peers unavailable")
	r, err := backoff.Retry(ctx, func() (HTTPResult, error) {
		r := call(ctx, post)
		if r.Status != http.StatusServiceUnavailable {
			return r, nil
		}
		r.check(t, http.StatusServiceUnavailable, post.WaitForPeers)
		return r, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(100*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatal("peers did not recover")
	}
	r.check(t, http.StatusOK, post.Want)
}

func drain(t *testing.T, post Post, peers map[string]string, deps map[string]Dependency) {
	t.Helper()
	armed, release := make(chan struct{}), make(chan struct{})
	releaseAll := sync.OnceFunc(func() { close(release) })
	defer releaseAll()
	holds := make(map[string]*Hold, len(peers))
	for id, peer := range peers {
		if deps[id].Register == nil {
			t.Fatalf("missing controlled service for %s", id)
		}
		listener, err := net.Listen("tcp", peer)
		if err != nil {
			t.Fatal(err)
		}
		server := grpc.NewServer()
		healthpb.RegisterHealthServer(server, health.NewServer())
		holds[id] = &Hold{armed: armed, entered: make(chan struct{}), release: release}
		deps[id].Register(server, holds[id])
		stopped := make(chan error, 1)
		go func() { stopped <- server.Serve(listener) }()
		t.Cleanup(func() {
			releaseAll()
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
	waitForPeers(t, post)
	close(armed)
	result := make(chan HTTPResult, 1)
	if len(holds) != 0 {
		drainClient := &http.Client{CheckRedirect: client.CheckRedirect}
		defer drainClient.CloseIdleConnections()
		reqCtx, cancelReq := context.WithTimeout(t.Context(), 15*time.Second)
		go func() {
			defer close(result)
			result <- callWith(reqCtx, drainClient, post)
		}()
		defer func() {
			releaseAll()
			cancelReq()
			for range result {
			}
		}()
		enterTimer := time.NewTimer(3 * time.Second)
		defer enterTimer.Stop()
		for id, h := range holds {
			select {
			case <-h.entered:
			case <-result:
				t.Fatalf("operation completed before reaching %s", id)
			case <-enterTimer.C:
				t.Fatalf("controlled RPC to %s did not start", id)
			case <-reqCtx.Done():
				t.Fatalf("controlled RPC to %s did not start", id)
			}
		}
	}
	fmt.Println("SMOKE_TERM")
	readiness(t, 503)
	call(t.Context(), post).check(t, 503, "unavailable")
	fmt.Println("SMOKE_WAIT_CLOSED")
	WaitClosed(t, os.Getenv("SMOKE_ADDR"), 2*time.Second)
	if len(holds) != 0 {
		fmt.Println("SMOKE_FINISH_REQUEST")
		releaseAll()
		(<-result).check(t, post.Status, post.Want)
	}
}
