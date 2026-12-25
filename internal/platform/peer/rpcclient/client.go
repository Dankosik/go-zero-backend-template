package rpcclient

import (
	"context"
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
	"example.com/backend/internal/platform/peer/internal/rpcmeta"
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
	if err := validatePeerName(peerName); err != nil {
		return nil, err
	}
	if err := validateLocalCaller(caller, target); err != nil {
		return nil, err
	}
	return connect(peerName, caller.MaxBytes, target, true, grpc.WithTransportCredentials(insecure.NewCredentials()))
}

func ConnectTLS(peerName string, caller Caller, target Target, files rpctls.TLS, serverName string) (*grpc.ClientConn, error) {
	if err := validatePeerName(peerName); err != nil {
		return nil, err
	}
	if err := validateTLSCaller(caller, target); err != nil {
		return nil, err
	}
	return connectTLS(peerName, caller.MaxBytes, target, files, serverName, true)
}

func ConnectWorkerTLS(peerName string, maxBytes int64, target Target, files rpctls.TLS, serverName string) (*grpc.ClientConn, error) {
	if err := validatePeerName(peerName); err != nil {
		return nil, err
	}
	if err := validateMaxBytes(maxBytes); err != nil {
		return nil, err
	}
	if _, _, err := endpoint.Target(target.Target); err != nil {
		return nil, err
	}
	if target.TimeoutMillis < minWorkerTimeoutMillis || target.TimeoutMillis > maxWorkerTimeoutMillis {
		return nil, errors.New("RPC client timeout must be 100..10000ms")
	}
	return connectTLS(peerName, maxBytes, target, files, serverName, false)
}

func validatePeerName(peerName string) error {
	if !validPeerName(peerName) {
		return errors.New("RPC peer name must be a lowercase identifier")
	}
	return nil
}

func validateMaxBytes(maxBytes int64) error {
	if maxBytes < minMaxBytes || maxBytes > maxMaxBytes {
		return errors.New("RPC client MaxBytes must be 256..1048576")
	}
	return nil
}

func connectTLS(peerName string, maxBytes int64, target Target, files rpctls.TLS, serverName string, reserveCaller bool) (*grpc.ClientConn, error) {
	creds, err := files.ClientCredentials(serverName)
	if err != nil {
		return nil, err
	}
	return connect(peerName, maxBytes, target, reserveCaller,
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
	if err := validateMaxBytes(caller.MaxBytes); err != nil {
		return err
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
	if err := validateMaxBytes(caller.MaxBytes); err != nil {
		return err
	}
	host, port, err := endpoint.Target(target.Target)
	if err != nil {
		return err
	}
	if endpoint.SameTarget(listen, host, port) {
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
	return func(parent context.Context, fullMethod string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		start := time.Now()
		method := rpcmeta.ParseFullMethod(fullMethod)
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
			code := status.Code(err)
			observeClientCall(parent, clientObservation{
				peer:    peerName,
				method:  method,
				code:    code,
				outcome: rpcOutcome(code, budgetExhausted),
				elapsed: time.Since(start),
			})
			return err
		}
		spanCtx, span := otel.Tracer(rpcmeta.ScopeName).Start(ctx, method.Full,
			trace.WithSpanKind(trace.SpanKindClient),
			trace.WithAttributes(
				attribute.String("rpc.system", "grpc"),
				attribute.String("rpc.peer", peerName),
				attribute.String("rpc.service", method.Service),
				attribute.String("rpc.method", method.Name),
			),
		)
		defer span.End()
		err := invoke(injectTraceContext(spanCtx), method.Full, req, reply, conn, opts...)
		if ctx.Err() != nil {
			err = status.FromContextError(ctx.Err()).Err()
		} else {
			err = rpcmeta.PublicStatus(err)
		}
		code := status.Code(err)
		obs := clientObservation{
			peer:    peerName,
			method:  method,
			code:    code,
			outcome: rpcOutcome(code, false),
			elapsed: time.Since(start),
		}
		span.SetAttributes(
			attribute.Int("rpc.grpc.status_code", int(obs.code)),
			attribute.String("rpc.outcome", obs.outcome),
		)
		if obs.code != codes.OK {
			span.SetStatus(otelcodes.Error, obs.code.String())
		}
		observeClientCall(spanCtx, obs)
		return err
	}
}

func observeClientCall(ctx context.Context, obs clientObservation) {
	recordClientMetrics(ctx, obs)
	if obs.code == codes.OK && obs.method.Full == health.Health_Check_FullMethodName {
		return
	}
	logx.WithContext(ctx).WithDuration(obs.elapsed).Infow("rpc client",
		logx.Field("peer", obs.peer),
		logx.Field("rpc_method", obs.method.Full),
		logx.Field("grpc_code", obs.code.String()),
		logx.Field("outcome", obs.outcome),
	)
}

func Ready(ctx context.Context, conn *grpc.ClientConn) bool {
	if conn == nil {
		return false
	}
	reply, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{})
	return err == nil && reply.GetStatus() == health.HealthCheckResponse_SERVING
}
