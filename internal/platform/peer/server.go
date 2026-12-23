package peer

import (
	"context"
	"crypto/x509"
	"errors"
	"net"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/core/service"
	"github.com/zeromicro/go-zero/core/syncx"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	grpcpeer "google.golang.org/grpc/peer"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"

	"example.com/backend/internal/platform/peer/internal/rpcmeta"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/runtime"
)

const (
	maxHeaderBytes       = 8 << 10
	maxConnectionIdle    = 5 * time.Minute
	minForceStopWait     = 500 * time.Millisecond
	maxConcurrentRPCs    = 1024
	healthStreamHeadroom = 1
)

var methodSegmentPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

var (
	ErrListen = errors.New("listen_failed")
	ErrServe  = errors.New("serve_failed")
)

type serverOptions struct {
	ready []func(context.Context) bool
	unary []grpc.UnaryServerInterceptor
}

type ServerOption func(*serverOptions) error

func WithReadiness(ready func(context.Context) bool) ServerOption {
	return func(o *serverOptions) error {
		if ready == nil {
			return errors.New("RPC readiness probe must not be nil")
		}
		o.ready = append(o.ready, ready)
		return nil
	}
}

func WithUnaryInterceptors(interceptors ...grpc.UnaryServerInterceptor) ServerOption {
	return func(o *serverOptions) error {
		for _, interceptor := range interceptors {
			if interceptor == nil {
				return errors.New("RPC unary interceptor must not be nil")
			}
		}
		o.unary = append(o.unary, interceptors...)
		return nil
	}
}

type Server struct {
	cfg      local.Server
	register func(*grpc.Server)
	ready    []func(context.Context) bool
	options  []grpc.ServerOption
	unary    []grpc.UnaryServerInterceptor

	mu           sync.Mutex
	started      bool
	stopped      bool
	drainAt      time.Time
	draining     chan struct{}
	stopDone     chan struct{}
	grpcServer   *grpc.Server
	healthServer *health.Server
}

func NewServer(name string, c local.Config, register func(*grpc.Server), opts ...ServerOption) (*Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return newServer(c.Server(), c.Service(name), nil, register, opts)
}

func NewTLSServer(name string, c local.Server, files TLS, allowedPeers []string, register func(*grpc.Server), opts ...ServerOption) (*Server, error) {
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
	return newServer(c, c.Service(name), peers, register, opts, grpc.Creds(creds))
}

func newServer(c local.Server, conf service.ServiceConf, allowedPeers []string, register func(*grpc.Server), serverOpts []ServerOption, grpcOpts ...grpc.ServerOption) (*Server, error) {
	if strings.TrimSpace(conf.Name) == "" || register == nil {
		return nil, errors.New("RPC service requires a name and a registration function")
	}
	var parsed serverOptions
	for _, opt := range serverOpts {
		if opt == nil {
			return nil, errors.New("RPC server option must not be nil")
		}
		if err := opt(&parsed); err != nil {
			return nil, err
		}
	}
	if err := conf.SetUp(); err != nil {
		return nil, err
	}
	local.ConfigureTrace()
	local.InstallSafeLogger()

	timeout := time.Duration(c.TimeoutMillis) * time.Millisecond
	draining := make(chan struct{})
	peers := slices.Clone(allowedPeers)

	opts := make([]grpc.ServerOption, 0, len(grpcOpts)+7)
	opts = append(opts, grpcOpts...)
	opts = append(opts,
		grpc.InTapHandle(func(ctx context.Context, _ *tap.Info) (context.Context, error) {
			if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= timeout {
				return ctx, nil
			}
			bounded, cancel := context.WithTimeout(ctx, timeout)
			return context.WithValue(bounded, tapCancelKey{}, cancel), nil
		}),
		grpc.StatsHandler(tapCancelStats{}),
		grpc.ConnectionTimeout(min(timeout, 2*time.Second)),
		grpc.MaxHeaderListSize(maxHeaderBytes),
		grpc.MaxRecvMsgSize(int(c.MaxBytes)),
		grpc.MaxSendMsgSize(int(c.MaxBytes)),
		grpc.MaxConcurrentStreams(uint32(min(max(c.MaxConcurrent, 1), maxConcurrentRPCs)+healthStreamHeadroom)),
	)

	unary := make([]grpc.UnaryServerInterceptor, 0, 1+len(parsed.unary))
	unary = append(unary, unaryServer(c.MaxConcurrent, timeout, draining, proc.Done(), peers))
	unary = append(unary, parsed.unary...)

	return &Server{
		cfg:      c,
		register: register,
		ready:    parsed.ready,
		options:  opts,
		unary:    unary,
		draining: draining,
		stopDone: make(chan struct{}),
	}, nil
}

func (s *Server) Serve(startup context.Context) error {
	if s == nil || s.register == nil {
		return errors.New("RPC server is not initialized")
	}
	if startup == nil {
		return errors.New("RPC server startup requires a context")
	}
	alreadyStopped, err := s.claimStart(startup)
	if err != nil {
		return err
	}
	if alreadyStopped {
		return nil
	}
	lis, err := (&net.ListenConfig{}).Listen(startup, "tcp", s.cfg.ListenOn)
	if err != nil {
		s.markAborted()
		if startup.Err() != nil {
			return startup.Err()
		}
		return ErrListen
	}
	return s.serveBound(startup, lis)
}

func (s *Server) serveWithListener(startup context.Context, lis net.Listener) error {
	if s == nil || s.register == nil {
		return errors.New("RPC server is not initialized")
	}
	if startup == nil {
		return errors.New("RPC server startup requires a context")
	}
	alreadyStopped, err := s.claimStart(startup)
	if err != nil {
		_ = lis.Close()
		return err
	}
	if alreadyStopped {
		_ = lis.Close()
		return nil
	}
	return s.serveBound(startup, lis)
}

func (s *Server) claimStart(startup context.Context) (alreadyStopped bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return false, errors.New("RPC server already started")
	}
	s.started = true
	if s.stopped {
		return true, nil
	}
	if err := startup.Err(); err != nil {
		s.abortLocked()
		return false, err
	}
	if isClosed(proc.Done()) {
		s.abortLocked()
		return false, context.Canceled
	}
	return false, nil
}

func (s *Server) markAborted() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.abortLocked()
}

func (s *Server) abortLocked() {
	s.beginDrainLocked()
	if !s.stopped {
		s.stopped = true
		close(s.stopDone)
	}
}

func (s *Server) serveBound(startup context.Context, lis net.Listener) error {
	h := health.NewServer()
	h.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)

	opts := make([]grpc.ServerOption, 0, len(s.options)+3)
	opts = append(opts, grpc.KeepaliveParams(keepalive.ServerParameters{
		MaxConnectionIdle: maxConnectionIdle,
	}))
	opts = append(opts, s.options...)
	opts = append(opts,
		grpc.ChainUnaryInterceptor(s.unary...),
		grpc.ChainStreamInterceptor(disableStream),
	)
	g := grpc.NewServer(opts...)
	healthpb.RegisterHealthServer(g, &readinessHealthServer{base: h, ready: s.ready})
	s.register(g)

	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		g.Stop()
		_ = lis.Close()
		return nil
	}
	if err := startup.Err(); err != nil {
		s.abortLocked()
		s.mu.Unlock()
		g.Stop()
		return errors.Join(err, lis.Close())
	}
	if isClosed(proc.Done()) {
		s.abortLocked()
		s.mu.Unlock()
		g.Stop()
		return errors.Join(context.Canceled, lis.Close())
	}
	s.grpcServer = g
	s.healthServer = h
	s.mu.Unlock()

	proc.AddWrapUpListener(s.beginDrain)
	proc.AddShutdownListener(s.Stop)

	if err := startup.Err(); err != nil {
		_ = lis.Close()
		s.Stop()
		return err
	}
	if isClosed(proc.Done()) {
		_ = lis.Close()
		s.Stop()
		return context.Canceled
	}

	err := g.Serve(lis)
	s.Stop()
	if err == nil || errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	return ErrServe
}

func (s *Server) Stop() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.draining == nil {
		s.mu.Unlock()
		return
	}
	s.beginDrainLocked()
	if s.stopped {
		done := s.stopDone
		s.mu.Unlock()
		<-done
		return
	}
	s.stopped = true
	g := s.grpcServer
	drainAt := s.drainAt
	done := s.stopDone
	s.mu.Unlock()

	defer close(done)
	if g == nil {
		return
	}
	timer := time.AfterFunc(s.forceStopBudget(drainAt), g.Stop)
	defer timer.Stop()
	g.GracefulStop()
}

func (s *Server) beginDrain() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.beginDrainLocked()
}

func (s *Server) beginDrainLocked() {
	if s.draining == nil {
		return
	}
	if s.drainAt.IsZero() {
		s.drainAt = time.Now()
		close(s.draining)
	}
	if s.healthServer != nil {
		s.healthServer.Shutdown()
	}
}

func (s *Server) forceStopBudget(drainAt time.Time) time.Duration {
	timeout := time.Duration(s.cfg.TimeoutMillis) * time.Millisecond
	total := max(time.Second, timeout) + minForceStopWait
	return max(minForceStopWait, total-time.Since(drainAt))
}

type tapCancelKey struct{}

type tapCancelStats struct{}

func (tapCancelStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (tapCancelStats) HandleRPC(ctx context.Context, st stats.RPCStats) {
	if _, ok := st.(*stats.End); ok {
		if cancel, ok := ctx.Value(tapCancelKey{}).(context.CancelFunc); ok {
			cancel()
		}
	}
}

func (tapCancelStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (tapCancelStats) HandleConn(context.Context, stats.ConnStats) {}

func disableStream(any, grpc.ServerStream, *grpc.StreamServerInfo, grpc.StreamHandler) error {
	return status.Error(codes.Unimplemented, "streaming is disabled")
}

type readinessHealthServer struct {
	healthpb.UnimplementedHealthServer
	base  *health.Server
	ready []func(context.Context) bool
}

func (h *readinessHealthServer) Check(ctx context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	for _, check := range h.ready {
		resp, err := h.base.Check(ctx, req)
		if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
			return resp, err
		}
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		if !check(ctx) {
			if ctx.Err() != nil {
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_NOT_SERVING}, nil
		}
	}
	if ctx.Err() != nil {
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	return h.base.Check(ctx, req)
}

func isClosed(ch <-chan struct{}) bool {
	if ch == nil {
		return false
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func ValidFullMethod(method string) bool {
	rest, ok := strings.CutPrefix(method, "/")
	if !ok {
		return false
	}
	svc, op, ok := strings.Cut(rest, "/")
	if !ok || svc == "" || op == "" || strings.Contains(op, "/") {
		return false
	}
	for seg := range strings.SplitSeq(svc, ".") {
		if !methodSegmentPattern.MatchString(seg) {
			return false
		}
	}
	return methodSegmentPattern.MatchString(op)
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

func (o *operationReport) update(ref string, outcome local.OperationOutcome) {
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
			o.outcome = string(outcome)
		} else {
			o.outcome = ""
		}
	}
}

func (o *operationReport) snapshot() (ref, outcome string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.ref, o.outcome
}

func Identity(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(identityKey{}).(string)
	return id, ok && id != ""
}

func ObserveAccess(ctx context.Context, callerKind local.CallerKind, reason local.AccessReason) {
	if report, ok := ctx.Value(accessKey{}).(*atomic.Pointer[accessReport]); ok {
		kind, normalized, valid := local.NormalizeAccess(callerKind, reason)
		if !valid {
			report.Store(&accessReport{})
			return
		}
		report.Store(&accessReport{kind: string(kind), reason: string(normalized)})
	}
}

func ObserveOperation(ctx context.Context, ref string, outcome local.OperationOutcome) {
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
		if !ValidFullMethod(method) {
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
			ObserveAccess(ctx, local.CallerService, local.AccessPeerDenied)
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		if _, ok := methods[info.FullMethod]; !ok {
			ObserveAccess(ctx, local.CallerService, local.AccessPeerDenied)
			return nil, status.Error(codes.PermissionDenied, "forbidden")
		}
		md, _ := metadata.FromIncomingContext(ctx)
		if !AllowedMetadata(md, false) {
			ObserveAccess(ctx, local.CallerService, local.AccessDelegationDenied)
			return nil, status.Error(codes.Unauthenticated, "unauthorized")
		}
		ObserveAccess(ctx, local.CallerService, local.AccessAllowed)
		return handle(ctx, req)
	}, nil
}

func unaryServer(limit int, timeout time.Duration, draining, procDone <-chan struct{}, allowedPeers []string) grpc.UnaryServerInterceptor {
	slots := syncx.NewLimit(limit)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (reply any, err error) {
		start := time.Now()
		svcName, methodName := rpcmeta.SplitFullMethod(info.FullMethod)
		spanCtx, span := otel.Tracer(rpcmeta.ScopeName).Start(extractTraceContext(ctx), info.FullMethod,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("rpc.system", "grpc"),
				attribute.String("rpc.service", svcName),
				attribute.String("rpc.method", methodName),
			),
		)
		ctx = spanCtx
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
			finishUnary(spanCtx, span, info.FullMethod, svcName, methodName, start, &access, &operation, code)
		}()

		if isClosed(draining) || isClosed(procDone) {
			_ = grpc.SetTrailer(ctx, metadata.Pairs("write-outcome", "uncommitted"))
			return nil, status.Error(codes.Unavailable, "shutting down")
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
			return nil, rpcmeta.PublicStatus(err)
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
		ObserveAccess(ctx, local.CallerService, local.AccessPeerDenied)
		return ctx, rpcmeta.PublicStatus(status.Error(codes.PermissionDenied, "forbidden"))
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		ObserveAccess(ctx, local.CallerService, local.AccessPeerDenied)
		return ctx, rpcmeta.PublicStatus(status.Error(codes.PermissionDenied, "forbidden"))
	}
	id, ok := rpctls.MatchPeer(tlsInfo.State, allowedPeers)
	if !ok {
		ObserveAccess(ctx, local.CallerService, local.AccessPeerDenied)
		return ctx, rpcmeta.PublicStatus(status.Error(codes.PermissionDenied, "forbidden"))
	}
	return context.WithValue(ctx, identityKey{}, id), nil
}
