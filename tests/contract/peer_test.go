//go:build foundation

package contract_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/gen/ratesv1"
	"example.com/backend/internal/probe"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type controlledPeer struct {
	ratesv1.UnimplementedRatesServiceServer
	calls   atomic.Int32
	checks  atomic.Int32
	entered chan context.Context
	release chan struct{}
	reply   *ratesv1.GetRateResponse
	err     error
}

func (p *controlledPeer) GetRate(ctx context.Context, req *ratesv1.GetRateRequest) (*ratesv1.GetRateResponse, error) {
	if p.calls.Add(1) != 1 || req.GetTier() != "priority" {
		return nil, status.Error(codes.Internal, "unexpected call")
	}
	p.entered <- ctx
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.release:
		return p.reply, p.err
	}
}

type pendingQuote struct {
	api    *process
	addr   string
	peer   *controlledPeer
	rpc    context.Context
	cancel context.CancelFunc
	result <-chan response
}

func startControlledPeer(t *testing.T, quotes string) (*process, string, *controlledPeer) {
	t.Helper()
	peer := &controlledPeer{
		entered: make(chan context.Context, 1),
		release: make(chan struct{}),
		reply:   &ratesv1.GetRateResponse{Tier: new("priority"), RateBps: new(int64(250))},
	}
	listener := listen(t)
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if _, ok := req.(*healthpb.HealthCheckRequest); ok {
			peer.checks.Add(1)
		}
		return next(ctx, req)
	}))
	healthpb.RegisterHealthServer(server, health.NewServer())
	ratesv1.RegisterRatesServiceServer(server, peer)
	go server.Serve(listener)
	t.Cleanup(func() {
		server.Stop()
		if calls := peer.calls.Load(); calls != 1 {
			t.Errorf("want one rate lookup, got %d", calls)
		}
	})

	addr := address(t)
	api := start(t, quotes, addr, listener.Addr().String())
	awaitReady(t, addr, 200)
	return api, addr, peer
}

func beginQuote(t *testing.T, quotes string) pendingQuote {
	t.Helper()
	api, addr, peer := startControlledPeer(t, quotes)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	req := quote(t, addr, paid).WithContext(ctx)
	result := make(chan response, 1)
	go func() { result <- send(req) }()
	var rpc context.Context
	select {
	case rpc = <-peer.entered:
	case early := <-result:
		t.Fatalf("no lookup before HTTP %d: %s %v", early.status, early.body, early.err)
	case <-time.After(2 * time.Second):
		t.Fatal("lookup did not start")
	}
	if deadline, ok := rpc.Deadline(); !ok || time.Until(deadline) > peerBudget+50*time.Millisecond {
		t.Fatalf("expected peer deadline within %s plus clock tolerance, got %v", peerBudget, deadline)
	}
	md, _ := metadata.FromIncomingContext(rpc)
	for key, values := range md {
		if strings.Contains(strings.Join(values, " "), marker) {
			t.Errorf("private HTTP input forwarded to RPC %q", key)
		}
	}
	return pendingQuote{api, addr, peer, rpc, cancel, result}
}

func checkPeer(t *testing.T, quotes string) {
	t.Run("freeAndZeroPaid", func(t *testing.T) {
		t.Parallel()
		_, addr, peer := startControlledPeer(t, quotes)
		close(peer.release)
		checks := peer.checks.Load()
		if checks == 0 {
			t.Fatal("readiness did not check Rates")
		}
		send(quote(t, addr, free)).check(t, 200, freeReply)
		if peer.calls.Load() != 0 || peer.checks.Load() != checks {
			t.Fatal("free quote contacted Rates")
		}
		send(quote(t, addr, `{"source":"remote","tier":"priority","amount_cents":0}`)).
			check(t, 200, `{"source":"remote","tier":"priority","amount_cents":0,"rate_bps":250,"fee_cents":0}`)
	})
	t.Run("unavailable", func(t *testing.T) {
		t.Parallel()
		q := beginQuote(t, quotes)
		q.peer.reply, q.peer.err = nil, status.Error(codes.Unavailable, marker)
		close(q.peer.release)
		(<-q.result).check(t, 503, "unavailable")
	})
	t.Run("invalidReply", func(t *testing.T) {
		t.Parallel()
		q := beginQuote(t, quotes)
		q.peer.reply.Tier = new(marker)
		close(q.peer.release)
		(<-q.result).check(t, 502, "invalid_reply")
	})
	t.Run("timeout", func(t *testing.T) {
		t.Parallel()
		q := beginQuote(t, quotes)
		(<-q.result).check(t, 504, "timeout")
	})
	t.Run("overloadAndCancel", func(t *testing.T) {
		t.Parallel()
		q := beginQuote(t, quotes)
		send(quote(t, q.addr, free)).check(t, 503, "unavailable")
		q.cancel()
		select {
		case <-q.rpc.Done():
			if !errors.Is(q.rpc.Err(), context.Canceled) {
				t.Errorf("peer context: %v", q.rpc.Err())
			}
		case <-time.After(time.Second):
			t.Fatal("HTTP cancellation did not reach Rates")
		}
		if err := (<-q.result).err; !errors.Is(err, context.Canceled) {
			t.Fatalf("HTTP cancellation: %v", err)
		}
		q.api.wait(t)
		for line := range bytes.Lines(q.api.logs.Bytes()) {
			var event struct {
				Status  int    `json:"status"`
				Context string `json:"context"`
			}
			if json.Unmarshal(line, &event) == nil && event.Context == context.Canceled.Error() {
				if event.Status != 500 {
					t.Errorf("logged HTTP %d after caller canceled the rate lookup", event.Status)
				}
				return
			}
		}
		t.Error("missing cancellation log for the rate lookup")
	})
	t.Run("drain", func(t *testing.T) {
		t.Parallel()
		q := beginQuote(t, quotes)
		q.api.signal(t)
		probe.WaitClosed(t, q.addr, 1500*time.Millisecond)
		close(q.peer.release)
		(<-q.result).check(t, 200, paidReply)
	})
}
