package peer

import (
	"context"
	"crypto/x509"
	"errors"
	"strings"
	"sync/atomic"
	"time"

	"example.com/backend/internal/platform/runtime"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/core/syncx"
	"github.com/zeromicro/go-zero/zrpc"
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
		Middlewares: zrpc.ServerMiddlewaresConf{Trace: true, Prometheus: true},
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

type accessReport struct {
	fields []logx.LogField
}

func Identity(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(identityKey{}).(string)
	return id, ok && id != ""
}

func ObserveAccess(ctx context.Context, callerKind, reason string) {
	if report, ok := ctx.Value(accessKey{}).(*atomic.Pointer[accessReport]); ok {
		report.Store(&accessReport{local.AccessFields(callerKind, reason)})
	}
}

func unaryServer(limit int, timeout time.Duration, draining <-chan struct{}, allowedPeers []string) grpc.UnaryServerInterceptor {
	slots := syncx.NewLimit(limit)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (reply any, err error) {
		var access atomic.Pointer[accessReport]
		defer func() {
			if recover() != nil {
				reply, err = nil, status.Error(codes.Internal, "internal error")
			}
			logger := logx.WithContext(ctx)
			if report := access.Load(); report != nil {
				logger = logger.WithFields(report.fields...)
			}
			logger.Infow("rpc", logx.Field("method", info.FullMethod), logx.Field("code", status.Code(err).String()))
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
