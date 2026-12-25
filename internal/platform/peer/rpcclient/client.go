package rpcclient

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"net/netip"
	"regexp"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/peer/internal/rpcmeta"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/correlation"
)

const (
	CallerReserve          = correlation.CallerReserve
	maxHeaderBytes         = 8 << 10
	minMaxBytes            = 256
	maxMaxBytes            = 1 << 20
	minWorkerTimeoutMillis = 100
	maxWorkerTimeoutMillis = 10000
	maxDurationMillis      = math.MaxInt64 / int64(time.Millisecond)
)

var (
	errCallerReserve = errors.New("caller reserve exhausted")
	peerNamePattern  = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
)

type clientOptions struct {
	meterProvider  metric.MeterProvider
	tracerProvider trace.TracerProvider
}

type Option func(*clientOptions) error

func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(o *clientOptions) error {
		o.meterProvider = mp
		return nil
	}
}

func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(o *clientOptions) error {
		o.tracerProvider = tp
		return nil
	}
}

func parseOptions(opts []Option) (clientOptions, error) {
	var parsed clientOptions
	for _, opt := range opts {
		if opt == nil {
			return clientOptions{}, errors.New("RPC client option must not be nil")
		}
		if err := opt(&parsed); err != nil {
			return clientOptions{}, err
		}
	}
	return parsed, nil
}

type Target struct {
	Target        string
	TimeoutMillis int64
}

type Caller struct {
	ListenOn      string
	TimeoutMillis int64
	MaxBytes      int64
}

func ConnectLocal(peerName string, caller Caller, target Target, opts ...Option) (*grpc.ClientConn, error) {
	if err := validatePeerName(peerName); err != nil {
		return nil, err
	}
	if err := (local.Peer{Target: target.Target, TimeoutMillis: target.TimeoutMillis}).Validate(local.Config{
		Profile:       "local",
		ListenOn:      caller.ListenOn,
		TimeoutMillis: caller.TimeoutMillis,
		MaxBytes:      caller.MaxBytes,
		MaxConcurrent: 1,
	}); err != nil {
		return nil, err
	}
	parsed, err := parseOptions(opts)
	if err != nil {
		return nil, err
	}
	return connect(peerName, caller.MaxBytes, target, true, parsed, grpc.WithTransportCredentials(insecure.NewCredentials()))
}

func ConnectTLS(peerName string, caller Caller, target Target, files rpctls.TLS, serverName string, opts ...Option) (*grpc.ClientConn, error) {
	if err := validatePeerName(peerName); err != nil {
		return nil, err
	}
	if err := (local.Peer{Target: target.Target, TimeoutMillis: target.TimeoutMillis}).ValidateServer(local.Server{
		ListenOn:           caller.ListenOn,
		TimeoutMillis:      caller.TimeoutMillis,
		MaxBytes:           caller.MaxBytes,
		MaxConcurrent:      1,
		ShutdownWaitMillis: maxDurationMillis,
	}); err != nil {
		return nil, err
	}
	parsed, err := parseOptions(opts)
	if err != nil {
		return nil, err
	}
	return connectTLS(peerName, caller.MaxBytes, target, files, serverName, true, parsed)
}

func ConnectWorkerTLS(peerName string, maxBytes int64, target Target, files rpctls.TLS, serverName string, opts ...Option) (*grpc.ClientConn, error) {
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
	parsed, err := parseOptions(opts)
	if err != nil {
		return nil, err
	}
	return connectTLS(peerName, maxBytes, target, files, serverName, false, parsed)
}

func validatePeerName(peerName string) error {
	if !peerNamePattern.MatchString(peerName) {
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

func connectTLS(peerName string, maxBytes int64, target Target, files rpctls.TLS, serverName string, reserveCaller bool, parsed clientOptions) (*grpc.ClientConn, error) {
	creds, err := files.ClientCredentials(serverName)
	if err != nil {
		return nil, err
	}
	return connect(peerName, maxBytes, target, reserveCaller, parsed,
		grpc.WithTransportCredentials(creds),
		grpc.WithAuthority(serverName),
	)
}

func connect(peerName string, maxBytes int64, target Target, reserveCaller bool, parsed clientOptions, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	peerAttr := attribute.String("rpc.peer", peerName)
	otelOpts := []otelgrpc.Option{
		otelgrpc.WithPropagators(propagation.TraceContext{}),
		otelgrpc.WithSpanAttributes(peerAttr),
		otelgrpc.WithMetricAttributes(peerAttr),
	}
	if parsed.meterProvider != nil {
		otelOpts = append(otelOpts, otelgrpc.WithMeterProvider(parsed.meterProvider))
	}
	if parsed.tracerProvider != nil {
		otelOpts = append(otelOpts, otelgrpc.WithTracerProvider(parsed.tracerProvider))
	}
	opts = append(opts,
		grpc.WithNoProxy(),
		grpc.WithDisableRetry(),
		grpc.WithDisableServiceConfig(),
		grpc.WithMaxHeaderListSize(maxHeaderBytes),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallSendMsgSize(int(maxBytes)),
			grpc.MaxCallRecvMsgSize(int(maxBytes)),
		),
		grpc.WithStatsHandler(clientStatsHandler{inner: otelgrpc.NewClientHandler(otelOpts...)}),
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

type clientStatsHandler struct {
	inner stats.Handler
}

func (h clientStatsHandler) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	if out, ok := metadata.FromOutgoingContext(ctx); ok {
		cleaned := out.Copy()
		cleaned.Delete("traceparent")
		cleaned.Delete("tracestate")
		cleaned.Delete("baggage")
		ctx = metadata.NewOutgoingContext(ctx, cleaned)
	}
	ctx = h.inner.TagRPC(ctx, info)
	if out, ok := metadata.FromOutgoingContext(ctx); ok {
		if len(out.Get("tracestate")) > 0 || len(out.Get("baggage")) > 0 {
			cleaned := out.Copy()
			cleaned.Delete("tracestate")
			cleaned.Delete("baggage")
			ctx = metadata.NewOutgoingContext(ctx, cleaned)
		}
	}
	return ctx
}

func (h clientStatsHandler) HandleRPC(ctx context.Context, st stats.RPCStats) {
	switch s := st.(type) {
	case *stats.OutHeader:
		if s.RemoteAddr != nil || s.LocalAddr != nil {
			stripped := *s
			stripped.RemoteAddr = nil
			stripped.LocalAddr = nil
			h.inner.HandleRPC(ctx, &stripped)
			return
		}
	case *stats.End:
		if s.Error != nil {
			sanitized := *s
			sanitized.Error = rpcmeta.PublicStatus(s.Error)
			h.inner.HandleRPC(ctx, &sanitized)
			return
		}
	}
	h.inner.HandleRPC(ctx, st)
}

func (h clientStatsHandler) TagConn(ctx context.Context, info *stats.ConnTagInfo) context.Context {
	return h.inner.TagConn(ctx, info)
}

func (h clientStatsHandler) HandleConn(ctx context.Context, st stats.ConnStats) {
	h.inner.HandleConn(ctx, st)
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
			logClientCall(parent, peerName, fullMethod, code, rpcOutcome(code, budgetExhausted), budgetExhausted, time.Since(start))
			return err
		}
		err := invoke(ctx, fullMethod, req, reply, conn, opts...)
		if ctx.Err() != nil {
			err = status.FromContextError(ctx.Err()).Err()
		} else {
			err = rpcmeta.PublicStatus(err)
		}
		code := status.Code(err)
		logClientCall(ctx, peerName, fullMethod, code, rpcOutcome(code, false), false, time.Since(start))
		return err
	}
}

func rpcOutcome(code codes.Code, budgetExhausted bool) string {
	if code == codes.OK {
		return "ok"
	}
	if budgetExhausted {
		return "budget_exhausted"
	}
	switch code {
	case codes.DeadlineExceeded:
		return "timeout"
	case codes.Unavailable:
		return "unavailable"
	case codes.PermissionDenied, codes.Unauthenticated:
		return "denied"
	case codes.Canceled:
		return "canceled"
	case codes.ResourceExhausted:
		return "overloaded"
	default:
		return "failed"
	}
}

func logClientCall(ctx context.Context, peerName, fullMethod string, code codes.Code, outcome string, warn bool, elapsed time.Duration) {
	if code == codes.OK && fullMethod == health.Health_Check_FullMethodName {
		return
	}
	level := slog.LevelInfo
	if warn {
		level = slog.LevelWarn
	}
	slog.LogAttrs(ctx, level, "rpc client",
		slog.String("peer", peerName),
		slog.String("rpc_method", fullMethod),
		slog.String("grpc_code", code.String()),
		slog.String("outcome", outcome),
		slog.Duration("duration", elapsed),
	)
}

func Ready(ctx context.Context, conn *grpc.ClientConn) bool {
	if conn == nil {
		return false
	}
	reply, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{})
	return err == nil && reply.GetStatus() == health.HealthCheckResponse_SERVING
}
