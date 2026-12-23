package peer

import (
	"context"
	"crypto/x509"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/core/syncx"
	"github.com/zeromicro/go-zero/zrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	grpcpeer "google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"

	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/runtime"
)

const maxHeaderBytes = 8 << 10

func NewServer(name string, c local.Config, register func(*grpc.Server)) (*zrpc.RpcServer, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return newServer(c.Server(), c.Service(name), nil, register)
}

func NewTLSServer(name string, c local.Server, files TLS, allowedPeers []string, register func(*grpc.Server)) (*zrpc.RpcServer, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	peers, err := rpctls.NormalizePeers(allowedPeers)
	if err != nil {
		return nil, err
	}
	creds, err := files.Credentials(peers, x509.ExtKeyUsageServerAuth)
	if err != nil {
		return nil, err
	}
	return newServer(c, c.Service(name), peers, register, grpc.Creds(creds))
}

func newServer(c local.Server, conf service.ServiceConf, allowedPeers []string, register func(*grpc.Server), opts ...grpc.ServerOption) (*zrpc.RpcServer, error) {
	if strings.TrimSpace(conf.Name) == "" || register == nil {
		return nil, errors.New("RPC service requires a name and a registration function")
	}
	timeout := time.Duration(c.TimeoutMillis) * time.Millisecond
	server, err := zrpc.NewServer(zrpc.RpcServerConf{
		ServiceConf: conf,
		ListenOn:    c.ListenOn,
		Health:      true,
		Middlewares: zrpc.ServerMiddlewaresConf{},
	}, func(g *grpc.Server) {
		register(g)
		proc.AddWrapUpListener(func() {
			time.AfterFunc(max(time.Second, timeout)+500*time.Millisecond, g.Stop)
		})
	})
	if err != nil {
		return nil, err
	}
	local.ConfigureTrace()
	local.InstallSafeLogger()

	server.AddOptions(opts...)
	server.AddOptions(
		grpc.InTapHandle(func(ctx context.Context, _ *tap.Info) (context.Context, error) {
			select {
			case <-proc.Done():
				return ctx, status.Error(codes.Unavailable, "shutting down")
			default:
			}
			if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= timeout {
				return ctx, nil
			}
			bounded, cancel := context.WithTimeout(ctx, timeout)
			context.AfterFunc(ctx, cancel)
			return bounded, nil
		}),
		grpc.ConnectionTimeout(min(timeout, 2*time.Second)),
		grpc.MaxHeaderListSize(maxHeaderBytes),
		grpc.MaxRecvMsgSize(int(c.MaxBytes)),
		grpc.MaxSendMsgSize(int(c.MaxBytes)),
		grpc.MaxConcurrentStreams(uint32(min(max(c.MaxConcurrent, 1), 1024)+1)),
	)
	server.AddUnaryInterceptors(unaryServer(c.MaxConcurrent, timeout, proc.Done(), allowedPeers))
	server.AddStreamInterceptors(func(any, grpc.ServerStream, *grpc.StreamServerInfo, grpc.StreamHandler) error {
		return status.Error(codes.Unimplemented, "streaming is disabled")
	})
	return server, nil
}

type accessKey struct{}

type (
	identityKey  struct{}
	operationKey struct{}
)

type accessReport struct {
	kind   string
	reason string
}

type operationReport struct {
	mu      sync.Mutex
	ref     string
	outcome string
}

func (o *operationReport) update(ref, outcome string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if ref != "" {
		if local.ValidOperationRef(ref) {
			o.ref = ref
		} else {
			o.ref = ""
		}
	}
	if outcome != "" {
		if local.ValidOperationOutcome(outcome) {
			o.outcome = outcome
		} else {
			o.outcome = ""
		}
	}
}

func (o *operationReport) snapshot() (string, string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.ref, o.outcome
}

func Identity(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(identityKey{}).(string)
	return id, ok && id != ""
}

func ObserveAccess(ctx context.Context, callerKind, reason string) {
	if report, ok := ctx.Value(accessKey{}).(*atomic.Pointer[accessReport]); ok {
		kind, normalized, valid := local.NormalizeAccess(callerKind, reason)
		if !valid {
			report.Store(&accessReport{})
			return
		}
		report.Store(&accessReport{kind: kind, reason: normalized})
	}
}

func ObserveOperation(ctx context.Context, ref, outcome string) {
	if report, ok := ctx.Value(operationKey{}).(*operationReport); ok {
		report.update(ref, outcome)
	}
}

func AllowedMetadata(md metadata.MD, allowAuthorization bool) bool {
	for key := range md {
		switch key {
		case ":authority", "content-type", "user-agent", "grpc-accept-encoding", "traceparent", "tracestate":
		case "authorization":
			if !allowAuthorization {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func ServiceOnlyInterceptor(allowedPeers, allowedMethods []string) (grpc.UnaryServerInterceptor, error) {
	peers, err := rpctls.NormalizePeers(allowedPeers)
	if err != nil {
		return nil, err
	}
	if len(allowedMethods) == 0 {
		return nil, errors.New("RPC requires at least one explicit method")
	}
	methods := make(map[string]struct{}, len(allowedMethods))
	for _, method := range allowedMethods {
		if !strings.HasPrefix(method, "/") || strings.Count(method, "/") != 2 || strings.TrimSpace(method) != method {
			return nil, errors.New("RPC method must be a canonical gRPC full method name")
		}
		if _, dup := methods[method]; dup {
			return nil, errors.New("RPC methods must be unique")
		}
		methods[method] = struct{}{}
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		peerDNS, ok := Identity(ctx)
		if !ok || !slices.Contains(peers, peerDNS) {
			ObserveAccess(ctx, "service", "peer_denied")
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		if _, ok := methods[info.FullMethod]; !ok {
			ObserveAccess(ctx, "service", "peer_denied")
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		md, _ := metadata.FromIncomingContext(ctx)
		if !AllowedMetadata(md, false) {
			ObserveAccess(ctx, "service", "delegation_denied")
			return nil, status.Error(codes.Unauthenticated, "unauthorized")
		}
		ObserveAccess(ctx, "service", "allowed")
		return handle(ctx, req)
	}, nil
}

func unaryServer(limit int, timeout time.Duration, draining <-chan struct{}, allowedPeers []string) grpc.UnaryServerInterceptor {
	slots := syncx.NewLimit(limit)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (reply any, err error) {
		start := time.Now()
		svcName, methodName := splitFullMethod(info.FullMethod)
		ctx, span := otel.Tracer(scopeName).Start(extractTraceContext(ctx), info.FullMethod,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("rpc.system", "grpc"),
				attribute.String("rpc.service", svcName),
				attribute.String("rpc.method", methodName),
			),
		)
		defer span.End()
		var access atomic.Pointer[accessReport]
		var operation operationReport
		defer func() {
			if recover() != nil {
				reply, err = nil, status.Error(codes.Internal, "internal error")
			}
			code := status.Code(err)
			if code != codes.OK {
				span.SetStatus(otelcodes.Error, code.String())
			}
			finishUnary(ctx, span, info.FullMethod, svcName, methodName, start, &access, &operation, code)
		}()

		select {
		case <-draining:
			_ = grpc.SetTrailer(ctx, metadata.Pairs("write-outcome", "uncommitted"))
			return nil, status.Error(codes.Unavailable, "shutting down")
		default:
		}
		if !slots.TryBorrow() {
			_ = grpc.SetTrailer(ctx, metadata.Pairs("write-outcome", "uncommitted"))
			return nil, status.Error(codes.ResourceExhausted, "busy")
		}
		defer func() { _ = slots.Return() }()

		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > timeout {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		ctx = context.WithValue(ctx, accessKey{}, &access)
		ctx, err = authenticatePeer(ctx, allowedPeers)
		if err != nil {
			return nil, err
		}
		ctx = context.WithValue(ctx, operationKey{}, &operation)
		reply, err = handle(ctx, req)
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		if err != nil {
			return nil, publicStatus(err)
		}
		return reply, nil
	}
}

func finishUnary(ctx context.Context, span trace.Span, fullMethod, svcName, methodName string, start time.Time, access *atomic.Pointer[accessReport], operation *operationReport, code codes.Code) {
	elapsed := time.Since(start)
	logger := logx.WithContext(ctx).WithDuration(elapsed)
	var accessReason string
	var extra []attribute.KeyValue
	if report := access.Load(); report != nil && report.reason != "" {
		accessReason = report.reason
		logger = logger.WithFields(logx.Field("caller_kind", report.kind), logx.Field("access_reason", report.reason))
		extra = append(extra,
			attribute.String("access.caller_kind", report.kind),
			attribute.String("access.reason", report.reason),
		)
	}
	opRef, opOutcome := operation.snapshot()
	if opRef != "" {
		if local.OperationRef(ctx) == "" {
			logger = logger.WithFields(logx.Field("op_ref", opRef))
		}
		extra = append(extra, attribute.String("operation.ref", opRef))
	}
	if opOutcome != "" {
		logger = logger.WithFields(logx.Field("op_outcome", opOutcome))
		extra = append(extra, attribute.String("operation.outcome", opOutcome))
	}
	span.SetAttributes(append(extra, attribute.Int("rpc.grpc.status_code", int(code)))...)
	recordServerMetrics(ctx, svcName, methodName, code, accessReason, opOutcome, elapsed)
	logger.Infow("rpc", logx.Field("method", fullMethod), logx.Field("code", code.String()))
}

func authenticatePeer(ctx context.Context, allowedPeers []string) (context.Context, error) {
	if len(allowedPeers) == 0 {
		return ctx, nil
	}
	p, ok := grpcpeer.FromContext(ctx)
	if !ok {
		ObserveAccess(ctx, "service", "peer_denied")
		return ctx, publicStatus(status.Error(codes.PermissionDenied, "forbidden"))
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		ObserveAccess(ctx, "service", "peer_denied")
		return ctx, publicStatus(status.Error(codes.PermissionDenied, "forbidden"))
	}
	id, ok := rpctls.MatchPeer(tlsInfo.State, allowedPeers)
	if !ok {
		ObserveAccess(ctx, "service", "peer_denied")
		return ctx, publicStatus(status.Error(codes.PermissionDenied, "forbidden"))
	}
	return context.WithValue(ctx, identityKey{}, id), nil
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
