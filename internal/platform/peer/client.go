package peer

import (
	"context"
	"crypto/x509"
	"errors"
	"net/netip"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/zrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/runtime"
)

func Connect(c local.Config, p local.Peer) (*grpc.ClientConn, error) {
	return ConnectNamed("peer", c, p)
}

func ConnectNamed(peerName string, c local.Config, p local.Peer) (*grpc.ClientConn, error) {
	if !validPeerName(peerName) {
		return nil, errors.New("RPC peer name must be a lowercase identifier")
	}
	if err := p.Validate(c); err != nil {
		return nil, err
	}
	return connect(peerName, c.Server(), p, true)
}

func ConnectTLS(c local.Server, p local.Peer, files TLS, serverName string) (*grpc.ClientConn, error) {
	return ConnectTLSNamed("peer", c, p, files, serverName)
}

const (
	minWorkerMaxBytes      = 256
	maxWorkerMaxBytes      = 1 << 20
	minWorkerTimeoutMillis = 100
	maxWorkerTimeoutMillis = 10000
)

func ConnectTLSNamed(peerName string, c local.Server, p local.Peer, files TLS, serverName string) (*grpc.ClientConn, error) {
	if !validPeerName(peerName) {
		return nil, errors.New("RPC peer name must be a lowercase identifier")
	}
	if err := p.ValidateServer(c); err != nil {
		return nil, err
	}
	creds, err := files.Credentials([]string{serverName}, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	return connect(peerName, c, p, true, zrpc.WithTransportCredentials(creds), zrpc.WithDialOption(grpc.WithAuthority(serverName)))
}

func ConnectWorkerTLS(peerName string, maxBytes int64, p local.Peer, files TLS, serverName string) (*grpc.ClientConn, error) {
	if !validPeerName(peerName) {
		return nil, errors.New("RPC peer name must be a lowercase identifier")
	}
	if maxBytes < minWorkerMaxBytes || maxBytes > maxWorkerMaxBytes {
		return nil, errors.New("RPC client MaxBytes must be 256..1048576")
	}
	if _, _, err := endpoint.Target(p.Target); err != nil {
		return nil, err
	}
	if p.TimeoutMillis < minWorkerTimeoutMillis || p.TimeoutMillis > maxWorkerTimeoutMillis {
		return nil, errors.New("RPC client timeout must be 100..10000ms")
	}
	creds, err := files.Credentials([]string{serverName}, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	return connect(peerName, local.Server{MaxBytes: maxBytes}, p, false,
		zrpc.WithTransportCredentials(creds), zrpc.WithDialOption(grpc.WithAuthority(serverName)))
}

func connect(peerName string, c local.Server, p local.Peer, reserveCaller bool, opts ...zrpc.ClientOption) (*grpc.ClientConn, error) {
	opts = append(opts,
		zrpc.WithDialOption(grpc.WithNoProxy()),
		zrpc.WithDialOption(grpc.WithDisableRetry()),
		zrpc.WithDialOption(grpc.WithDisableServiceConfig()),
		zrpc.WithDialOption(grpc.WithMaxHeaderListSize(maxHeaderBytes)),
		zrpc.WithDialOption(grpc.WithDefaultCallOptions(
			grpc.MaxCallSendMsgSize(int(c.MaxBytes)), grpc.MaxCallRecvMsgSize(int(c.MaxBytes)),
		)),
		zrpc.WithUnaryClientInterceptor(callBudget(peerName, time.Duration(p.TimeoutMillis)*time.Millisecond, reserveCaller)),
	)
	conf := zrpc.RpcClientConf{
		BalancerName: grpc.PickFirstBalancerName,
		NonBlock:     true,
		Middlewares:  zrpc.ClientMiddlewaresConf{},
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

var errCallerReserve = errors.New("caller reserve exhausted")

type reserveKey struct{}

func WithReserve(ctx context.Context, reserve time.Duration) (context.Context, context.CancelFunc) {
	end, ok := ctx.Deadline()
	if !ok || reserve <= 0 {
		return context.WithCancel(ctx)
	}
	if ctx.Value(reserveKey{}) == nil {
		ctx = context.WithValue(ctx, reserveKey{}, ctx)
	}
	return context.WithDeadlineCause(ctx, end.Add(-reserve), errCallerReserve)
}

func callBudget(peerName string, timeout time.Duration, reserveCaller bool) grpc.UnaryClientInterceptor {
	return func(parent context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		start := time.Now()
		svcName, methodName := splitFullMethod(method)
		var ctx context.Context
		var cancel context.CancelFunc
		caller, reserved := parent.Value(reserveKey{}).(context.Context)
		if !reserveCaller || reserved {
			ctx, cancel = context.WithTimeout(parent, timeout)
		} else {
			ctx, cancel = local.OperationContext(parent, timeout)
		}
		defer cancel()
		if ctx.Err() != nil {
			err := status.FromContextError(ctx.Err()).Err()
			budgetExhausted := parent.Err() == nil && errors.Is(ctx.Err(), context.DeadlineExceeded)
			if reserved && errors.Is(context.Cause(ctx), errCallerReserve) {
				budgetExhausted = caller.Err() == nil
			}
			observeClientCall(parent, peerName, svcName, methodName, method, err, budgetExhausted, time.Since(start))
			return err
		}
		spanCtx, span := otel.Tracer(scopeName).Start(ctx, method,
			trace.WithSpanKind(trace.SpanKindClient),
			trace.WithAttributes(
				attribute.String("rpc.system", "grpc"),
				attribute.String("rpc.peer", peerName),
				attribute.String("rpc.service", svcName),
				attribute.String("rpc.method", methodName),
			),
		)
		defer span.End()
		err := invoke(injectTraceContext(spanCtx), method, req, reply, conn, opts...)
		if ctx.Err() != nil {
			err = status.FromContextError(ctx.Err()).Err()
		} else {
			err = publicStatus(err)
		}
		elapsed := time.Since(start)
		code := status.Code(err)
		outcome := rpcOutcome(err, false)
		span.SetAttributes(
			attribute.Int("rpc.grpc.status_code", int(code)),
			attribute.String("rpc.outcome", outcome),
		)
		if code != codes.OK {
			span.SetStatus(otelcodes.Error, code.String())
		}
		observeClientCall(spanCtx, peerName, svcName, methodName, method, err, false, elapsed)
		return err
	}
}

func observeClientCall(ctx context.Context, peerName, svcName, methodName, method string, err error, budgetExhausted bool, elapsed time.Duration) {
	code := status.Code(err)
	outcome := rpcOutcome(err, budgetExhausted)
	recordClientMetrics(ctx, peerName, svcName, methodName, code, outcome, elapsed)
	if err == nil && method == health.Health_Check_FullMethodName {
		return
	}
	logx.WithContext(ctx).WithDuration(elapsed).Infow("rpc client",
		logx.Field("peer", peerName),
		logx.Field("rpc_method", method),
		logx.Field("grpc_code", code.String()),
		logx.Field("outcome", outcome),
	)
}

func Ready(ctx context.Context, conn *grpc.ClientConn) bool {
	if conn == nil {
		return false
	}
	reply, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{})
	return err == nil && reply.GetStatus() == health.HealthCheckResponse_SERVING
}
