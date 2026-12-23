package peer

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zeromicro/go-zero/core/logx/logtest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/runtime"
)

func TestClientReservesTimeForCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := logtest.NewCollector(t)
		call := callBudget("rates", 400*time.Millisecond, true)
		for _, tc := range []struct{ parent, want time.Duration }{
			{time.Second, 400 * time.Millisecond},
			{425 * time.Millisecond, 375 * time.Millisecond},
			{350 * time.Millisecond, 300 * time.Millisecond},
			{200 * time.Millisecond, 150 * time.Millisecond},
			{100 * time.Millisecond, 50 * time.Millisecond},
			{local.CallerReserve + time.Nanosecond, time.Nanosecond},
			{50 * time.Millisecond, 0},
			{10 * time.Millisecond, 0},
		} {
			logs.Reset()
			parent, cancel := context.WithTimeout(t.Context(), tc.parent)
			var budget time.Duration
			err := call(parent, "/rates.v1.RatesService/GetRate", nil, nil, nil, func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				deadline, ok := ctx.Deadline()
				if !ok || tc.want == 0 {
					t.Fatal("sent a request without a budget")
				}
				budget = time.Until(deadline)
				<-ctx.Done()
				return nil
			})
			if budget != tc.want || status.Code(err) != codes.DeadlineExceeded || parent.Err() != nil {
				t.Errorf("parent %s: budget %s, error %v, parent error %v", tc.parent, budget, err, parent.Err())
			}
			var event struct {
				Content, Peer, Outcome string
				RPCMethod              string `json:"rpc_method"`
				Code                   string `json:"grpc_code"`
			}
			if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
				t.Fatalf("missing client log: %v (%s)", err, logs.String())
			}
			wantOutcome := "timeout"
			if tc.want == 0 {
				wantOutcome = "budget_exhausted"
			}
			if event.Content != "rpc client" || event.Peer != "rates" || event.RPCMethod != "/rates.v1.RatesService/GetRate" || event.Outcome != wantOutcome || event.Code != codes.DeadlineExceeded.String() {
				t.Errorf("parent %s: got log %+v, want outcome %s", tc.parent, event, wantOutcome)
			}
			cancel()
		}
		logs.Reset()
		parent, cancel := context.WithTimeout(t.Context(), local.CallerReserve)
		cancel()
		err := call(parent, "/rates.v1.RatesService/GetRate", nil, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			t.Fatal("sent a canceled request")
			return nil
		})
		if status.Code(err) != codes.Canceled || !strings.Contains(logs.String(), `"outcome":"canceled"`) {
			t.Errorf("canceled at the reserve boundary: %v %s", err, logs.String())
		}
	})
}

func TestClientReservedStage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logtest.Discard(t)
		call := callBudget("catalog", time.Second, true)
		check := func(ctx context.Context, want time.Duration) {
			t.Helper()
			var got time.Duration
			err := call(ctx, "", nil, nil, nil, func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				end, _ := ctx.Deadline()
				got = time.Until(end)
				return nil
			})
			if err != nil || got != want {
				t.Errorf("got %s, %v, want %s", got, err, want)
			}
		}

		parent, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		stage, finish := WithReserve(parent, 300*time.Millisecond)
		defer finish()
		check(stage, 700*time.Millisecond)
		preview, stop := context.WithTimeout(stage, 120*time.Millisecond)
		defer stop()
		check(preview, 120*time.Millisecond)

		short, done := context.WithTimeout(parent, 100*time.Millisecond)
		defer done()
		optional, release := context.WithTimeout(short, 120*time.Millisecond)
		defer release()
		check(optional, 50*time.Millisecond)
		unreserved, closeStage := WithReserve(short, 0)
		defer closeStage()
		check(unreserved, 50*time.Millisecond)
	})
}

func TestClientExpiredStageBeforeDispatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := logtest.NewCollector(t)
		call := callBudget("invitations", time.Second, true)
		check := func(ctx context.Context, want codes.Code, outcome string) {
			t.Helper()
			logs.Reset()
			err := call(ctx, "/invitations.v1.InvitationsService/CreateInvitation", nil, nil, nil,
				func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
					t.Fatal("sent a request after stage cancellation")
					return nil
				})
			var event struct{ Outcome string }
			if status.Code(err) != want || json.Unmarshal(logs.Bytes(), &event) != nil || event.Outcome != outcome {
				t.Fatalf("want %s/%s, got %v and %s", want, outcome, err, logs.String())
			}
		}

		caller, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		stage, finish := WithReserve(caller, local.CallerReserve)
		defer finish()
		preview, stop := context.WithTimeout(stage, 10*time.Millisecond)
		defer stop()
		<-preview.Done()
		check(preview, codes.DeadlineExceeded, "timeout")
		<-stage.Done()
		check(stage, codes.DeadlineExceeded, "budget_exhausted")
		<-caller.Done()
		check(stage, codes.DeadlineExceeded, "timeout")

		short, closeCaller := context.WithTimeout(t.Context(), local.CallerReserve)
		exhausted, closeStage := WithReserve(short, local.CallerReserve)
		defer closeStage()
		check(exhausted, codes.DeadlineExceeded, "budget_exhausted")
		closeCaller()
		canceled, release := WithReserve(short, local.CallerReserve)
		defer release()
		check(canceled, codes.Canceled, "canceled")
	})
}

func TestClientHealthLimitsAndCancellation(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	observed := make(chan error, 1)
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if check, ok := req.(*healthpb.HealthCheckRequest); ok && check.GetService() == "block" {
			cancel()
			<-ctx.Done()
			observed <- ctx.Err()
			return nil, ctx.Err()
		}
		return next(ctx, req)
	}))
	probe := health.NewServer()
	healthpb.RegisterHealthServer(server, probe)
	stopped := make(chan error, 1)
	go func() { stopped <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})

	c := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", MaxBytes: 256, MaxConcurrent: 1, TimeoutMillis: 1500}
	conn, err := Connect(c, local.Peer{Target: listener.Addr().String(), TimeoutMillis: 1000})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if !Ready(t.Context(), conn) {
		t.Fatal("serving peer reported unavailable")
	}
	probe.Shutdown()
	if Ready(t.Context(), conn) {
		t.Fatal("non-serving peer reported ready")
	}
	probe.Resume()

	client := healthpb.NewHealthClient(conn)
	req := &healthpb.HealthCheckRequest{Service: strings.Repeat("x", 253)}
	if proto.Size(req) != int(c.MaxBytes) {
		t.Fatal("expected a request at the exact wire limit")
	}
	probe.SetServingStatus(req.GetService(), healthpb.HealthCheckResponse_SERVING)
	if _, err := client.Check(t.Context(), req); err != nil {
		t.Fatalf("at limit: %v", err)
	}
	req.Service += "x"
	if _, err := client.Check(t.Context(), req); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversized request: %v", err)
	}
	if _, err := client.List(t.Context(), &healthpb.HealthListRequest{}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversized response: %v", err)
	}
	if _, err := client.Check(t.Context(), &healthpb.HealthCheckRequest{Service: "unknown"}); status.Code(err) != codes.NotFound || strings.Contains(err.Error(), "unknown service") {
		t.Fatalf("expected redacted status, got %v", err)
	}
	if _, err := client.Check(ctx, &healthpb.HealthCheckRequest{Service: "block"}); status.Code(err) != codes.Canceled {
		t.Fatalf("canceled request: %v", err)
	}
	select {
	case err := <-observed:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("server observed %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation did not reach the server")
	}
}
