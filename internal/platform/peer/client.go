package peer

import (
	"context"
	"time"

	"example.com/backend/internal/platform/local"

	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func Connect(c local.Config, p local.Peer) (*grpc.ClientConn, error) {
	if err := p.Validate(c); err != nil {
		return nil, err
	}
	client, err := zrpc.NewClient(zrpc.RpcClientConf{
		Endpoints:   []string{p.Target},
		NonBlock:    true,
		Middlewares: zrpc.ClientMiddlewaresConf{Trace: true, Prometheus: true},
	},
		zrpc.WithDialOption(grpc.WithNoProxy()),
		zrpc.WithDialOption(grpc.WithDisableRetry()),
		zrpc.WithDialOption(grpc.WithDisableServiceConfig()),
		zrpc.WithDialOption(grpc.WithDefaultServiceConfig("{}")),
		zrpc.WithDialOption(grpc.WithMaxHeaderListSize(maxHeaderBytes)),
		zrpc.WithDialOption(grpc.WithDefaultCallOptions(
			grpc.MaxCallSendMsgSize(int(c.MaxBytes)), grpc.MaxCallRecvMsgSize(int(c.MaxBytes)),
		)),
		zrpc.WithUnaryClientInterceptor(callBudget(time.Duration(p.TimeoutMillis)*time.Millisecond)),
	)
	if err != nil {
		return nil, err
	}
	return client.Conn(), nil
}

func callBudget(timeout time.Duration) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		deadline := time.Now().Add(timeout)
		if parent, ok := ctx.Deadline(); ok && parent.Add(-local.CallerReserve).Before(deadline) {
			deadline = parent.Add(-local.CallerReserve)
		}
		ctx, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		err := invoke(ctx, method, req, reply, conn, opts...)
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		return publicStatus(err)
	}
}

func Ready(ctx context.Context, conn *grpc.ClientConn) bool {
	if conn == nil {
		return false
	}
	reply, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{})
	return err == nil && reply.GetStatus() == health.HealthCheckResponse_SERVING
}
