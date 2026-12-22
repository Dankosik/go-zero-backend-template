package peer

import (
	"context"
	"crypto/x509"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"example.com/backend/internal/platform/runtime"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/core/syncx"
	"github.com/zeromicro/go-zero/zrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	grpcpeer "google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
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
	peers, err := normalizePeers(allowedPeers)
	if err != nil {
		return nil, err
	}
	creds, err := files.credentials(peers, x509.ExtKeyUsageServerAuth)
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
		grpc.MaxConcurrentStreams(uint32(c.MaxConcurrent+1)),
	)
	server.AddUnaryInterceptors(unaryServer(c.MaxConcurrent, timeout, proc.Done(), allowedPeers))
	server.AddStreamInterceptors(func(any, grpc.ServerStream, *grpc.StreamServerInfo, grpc.StreamHandler) error {
		return status.Error(codes.Unimplemented, "streaming is disabled")
	})
	return server, nil
}

type accessKey struct{}

type identityKey struct{}
type operationKey struct{}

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
		var access atomic.Pointer[accessReport]
		var operation operationReport
		defer func() {
			if recover() != nil {
				reply, err = nil, status.Error(codes.Internal, "internal error")
			}
			elapsed := time.Since(start)
			code := status.Code(err)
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
			finishSpan(span, code, extra...)
			recordServerMetrics(ctx, svcName, methodName, code, accessReason, opOutcome, elapsed)
			logger.Infow("rpc", logx.Field("method", info.FullMethod), logx.Field("code", code.String()))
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
		if len(allowedPeers) > 0 {
			p, ok := grpcpeer.FromContext(ctx)
			if !ok {
				ObserveAccess(ctx, "service", "peer_denied")
				return nil, publicStatus(status.Error(codes.PermissionDenied, "forbidden"))
			}
			tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
			if !ok {
				ObserveAccess(ctx, "service", "peer_denied")
				return nil, publicStatus(status.Error(codes.PermissionDenied, "forbidden"))
			}
			id, ok := matchPeer(tlsInfo.State, allowedPeers)
			if !ok {
				ObserveAccess(ctx, "service", "peer_denied")
				return nil, publicStatus(status.Error(codes.PermissionDenied, "forbidden"))
			}
			ctx = context.WithValue(ctx, identityKey{}, id)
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
