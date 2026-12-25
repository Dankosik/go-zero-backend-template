package probe

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func RPC(t *testing.T, check func(context.Context, grpc.ClientConnInterface)) {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+os.Getenv("SMOKE_ADDR"), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithNoProxy(), grpc.WithDisableRetry())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Error("RPC smoke connection did not close cleanly")
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	health := healthpb.NewHealthClient(conn)
	resp, err := health.Check(ctx, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true))
	if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("expected SERVING (%v)", err)
	}
	check(ctx, conn)
	switch os.Getenv("SMOKE_MODE") {
	case "healthy":
	case "drain":
		fmt.Println("SMOKE_TERM")
		stillServing := errors.New("RPC health still serving")
		_, err := backoff.Retry(ctx, func() (struct{}, error) {
			_, err := health.Check(ctx, &healthpb.HealthCheckRequest{})
			if status.Code(err) == codes.Unavailable {
				return struct{}{}, nil
			}
			if err != nil {
				return struct{}{}, backoff.Permanent(err)
			}
			return struct{}{}, stillServing
		}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
		if err != nil {
			t.Fatal(err)
		}
		fmt.Println("SMOKE_WAIT_CLOSED")
		WaitClosed(t, os.Getenv("SMOKE_ADDR"), 2*time.Second)
	default:
		t.Fatal("expected healthy or drain")
	}
}
