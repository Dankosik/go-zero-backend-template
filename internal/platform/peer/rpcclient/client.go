package rpcclient

import (
	"context"
	"crypto/x509"
	"errors"
	"math"
	"net/netip"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/runtime/correlation"
)

const (
	CallerReserve          = correlation.CallerReserve
	maxHeaderBytes         = 8 << 10
	minMaxBytes            = 256
	maxMaxBytes            = 1 << 20
	minCallerTimeoutMillis = 100
	maxLocalTimeoutMillis  = 2000
	minPeerTimeoutMillis   = 25
	minWorkerTimeoutMillis = 100
	maxWorkerTimeoutMillis = 10000
	maxDurationMillis      = math.MaxInt64 / int64(time.Millisecond)
)

var (
	localAddress     = netip.AddrFrom4([4]byte{127, 0, 0, 1})
	errCallerReserve = errors.New("caller reserve exhausted")
)

type Target struct {
	Target        string
	TimeoutMillis int64
}

type Caller struct {
	ListenOn      string
	TimeoutMillis int64
	MaxBytes      int64
}

func ConnectLocal(peerName string, caller Caller, target Target) (*grpc.ClientConn, error) {
	if !validPeerName(peerName) {
		return nil, errors.New("RPC peer name must be a lowercase identifier")
	}
	if err := validateLocalCaller(caller, target); err != nil {
		return nil, err
	}
	return connect(peerName, caller.MaxBytes, target, true, grpc.WithTransportCredentials(insecure.NewCredentials()))
}

func ConnectTLS(peerName string, caller Caller, target Target, files rpctls.TLS, serverName string) (*grpc.ClientConn, error) {
	if !validPeerName(peerName) {
		return nil, errors.New("RPC peer name must be a lowercase identifier")
	}
	if err := validateTLSCaller(caller, target); err != nil {
		return nil, err
	}
	creds, err := files.Credentials([]string{serverName}, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	return connect(peerName, caller.MaxBytes, target, true,
		grpc.WithTransportCredentials(creds),
		grpc.WithAuthority(serverName),
	)
}

func ConnectWorkerTLS(peerName string, maxBytes int64, target Target, files rpctls.TLS, serverName string) (*grpc.ClientConn, error) {
	if !validPeerName(peerName) {
		return nil, errors.New("RPC peer name must be a lowercase identifier")
	}
	if maxBytes < minMaxBytes || maxBytes > maxMaxBytes {
		return nil, errors.New("RPC client MaxBytes must be 256..1048576")
	}
	if _, _, err := endpoint.Target(target.Target); err != nil {
		return nil, err
	}
	if target.TimeoutMillis < minWorkerTimeoutMillis || target.TimeoutMillis > maxWorkerTimeoutMillis {
		return nil, errors.New("RPC client timeout must be 100..10000ms")
	}
	creds, err := files.Credentials([]string{serverName}, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	return connect(peerName, maxBytes, target, false,
		grpc.WithTransportCredentials(creds),
		grpc.WithAuthority(serverName),
	)
}

func validateLocalCaller(caller Caller, target Target) error {
	listen, err := endpoint.Listener(caller.ListenOn)
	if err != nil || listen.Addr() != localAddress {
		return errors.New("caller must use a 127.0.0.1:port listener")
	}
	if caller.TimeoutMillis < minCallerTimeoutMillis || caller.TimeoutMillis > maxLocalTimeoutMillis {
		return errors.New("caller TimeoutMillis must be 100..2000")
	}
	if caller.MaxBytes < minMaxBytes || caller.MaxBytes > maxMaxBytes {
		return errors.New("MaxBytes must be 256..1048576")
	}
	dst, err := endpoint.Listener(target.Target)
	if err != nil || dst.Addr() != localAddress || target.Target == caller.ListenOn {
		return errors.New("peer must use a distinct 127.0.0.1:port")
	}
	return validatePeerTimeout(target.TimeoutMillis, caller.TimeoutMillis)
}

func validateTLSCaller(caller Caller, target Target) error {
	listen, err := endpoint.Listener(caller.ListenOn)
	if err != nil {
		return err
	}
	if caller.TimeoutMillis < minCallerTimeoutMillis || caller.TimeoutMillis > maxDurationMillis {
		return errors.New("caller TimeoutMillis must be >= 100")
	}
	if caller.MaxBytes < minMaxBytes || caller.MaxBytes > maxMaxBytes {
		return errors.New("MaxBytes must be 256..1048576")
	}
	host, port, err := endpoint.Target(target.Target)
	if err != nil {
		return err
	}
	ip, _ := netip.ParseAddr(host)
	if port == listen.Port() && (ip == listen.Addr() ||
		listen.Addr().IsUnspecified() && (ip.IsLoopback() || host == "localhost") ||
		listen.Addr().IsLoopback() && host == "localhost") {
		return errors.New("peer must use a distinct address")
	}
	return validatePeerTimeout(target.TimeoutMillis, caller.TimeoutMillis)
}

func validatePeerTimeout(peerMillis, callerMillis int64) error {
	if peerMillis < minPeerTimeoutMillis || peerMillis > callerMillis-CallerReserve.Milliseconds() {
		return errors.New("peer requires at least 25ms and a 50ms caller reserve")
	}
	return nil
}

func connect(peerName string, maxBytes int64, target Target, reserveCaller bool, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	opts = append(opts,
		grpc.WithNoProxy(),
		grpc.WithDisableRetry(),
		grpc.WithDisableServiceConfig(),
		grpc.WithMaxHeaderListSize(maxHeaderBytes),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallSendMsgSize(int(maxBytes)),
			grpc.MaxCallRecvMsgSize(int(maxBytes)),
		),
		grpc.WithUnaryInterceptor(callBudget(peerName, time.Duration(target.TimeoutMillis)*time.Millisecond, reserveCaller)),
	)
	dialTarget := "dns:///" + target.Target
	if _, err := netip.ParseAddrPort(target.Target); err == nil {
		dialTarget = "passthrough:///" + target.Target
	}
	conn, err := grpc.NewClient(dialTarget, opts...)
	if err != nil {
		return nil, errors.New("RPC client initialization failed")
	}
	return conn, nil
}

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
			ctx, cancel = correlation.OperationContext(parent, timeout)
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

func publicStatus(err error) error {
	if err == nil {
		return nil
	}
	code := status.Code(err)
	if code == codes.Unknown {
		code = status.FromContextError(err).Code()
	}
	return status.Error(code, code.String())
}
