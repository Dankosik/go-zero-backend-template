package peer

import (
	"context"
	"crypto/x509"
	"errors"
	"net/netip"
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
	return connect(c.Server(), p)
}

func ConnectTLS(c local.Server, p local.Peer, files TLS, serverName string) (*grpc.ClientConn, error) {
	if err := p.ValidateServer(c); err != nil {
		return nil, err
	}
	creds, err := files.credentials(serverName, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	return connect(c, p, zrpc.WithTransportCredentials(creds), zrpc.WithDialOption(grpc.WithAuthority(serverName)))
}

func connect(c local.Server, p local.Peer, opts ...zrpc.ClientOption) (*grpc.ClientConn, error) {
	opts = append(opts,
		zrpc.WithDialOption(grpc.WithNoProxy()),
		zrpc.WithDialOption(grpc.WithDisableRetry()),
		zrpc.WithDialOption(grpc.WithDisableServiceConfig()),
		zrpc.WithDialOption(grpc.WithMaxHeaderListSize(maxHeaderBytes)),
		zrpc.WithDialOption(grpc.WithDefaultCallOptions(
			grpc.MaxCallSendMsgSize(int(c.MaxBytes)), grpc.MaxCallRecvMsgSize(int(c.MaxBytes)),
		)),
		zrpc.WithUnaryClientInterceptor(callBudget(time.Duration(p.TimeoutMillis)*time.Millisecond)),
	)
	conf := zrpc.RpcClientConf{
		BalancerName: grpc.PickFirstBalancerName,
		NonBlock:     true,
		Middlewares:  zrpc.ClientMiddlewaresConf{Trace: true, Prometheus: true},
	}
	if _, err := netip.ParseAddrPort(p.Target); err == nil {
		conf.Endpoints = []string{p.Target}
	} else {
		conf.Target = "dns:///" + p.Target
	}
	client, err := zrpc.NewClient(conf, opts...)
	if err != nil {
		return nil, errors.New("RPC client initialization failed")
	}
	return client.Conn(), nil
}

type reserveKey struct{}

func WithReserve(ctx context.Context, reserve time.Duration) (context.Context, context.CancelFunc) {
	end, ok := ctx.Deadline()
	if !ok || reserve <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithDeadline(context.WithValue(ctx, reserveKey{}, true), end.Add(-reserve))
}

func callBudget(timeout time.Duration) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		deadline := time.Now().Add(timeout)
		if parent, ok := ctx.Deadline(); ok && ctx.Value(reserveKey{}) == nil && parent.Add(-local.CallerReserve).Before(deadline) {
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
