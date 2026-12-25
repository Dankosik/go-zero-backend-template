package peer

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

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
	"example.com/backend/internal/platform/runtime/correlation"
)

const (
	maxHeaderBytes       = 8 << 10
	maxConnectionIdle    = 5 * time.Minute
	wrapUpWait           = time.Second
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
	wrapUp   time.Duration

	mu           sync.Mutex
	started      bool
	stopped      bool
	drainAt      time.Time
	draining     chan struct{}
	stopSignal   chan struct{}
	stopDone     chan struct{}
	serveCtx     atomic.Pointer[context.Context]
	grpcServer   *grpc.Server
	healthServer *health.Server
}

func NewServer(name string, c local.Config, register func(*grpc.Server), opts ...ServerOption) (*Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return newServer(c.Server(), name, nil, register, opts)
}

func NewTLSServer(name string, c local.Server, files TLS, allowedPeers []string, register func(*grpc.Server), opts ...ServerOption) (*Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	peers, err := rpctls.NormalizePeers(allowedPeers)
	if err != nil {
		return nil, err
	}
	creds, err := files.ServerCredentials(peers)
	if err != nil {
		return nil, err
	}
	return newServer(c, name, peers, register, opts, grpc.Creds(creds))
}

func newServer(c local.Server, name string, allowedPeers []string, register func(*grpc.Server), serverOpts []ServerOption, grpcOpts ...grpc.ServerOption) (*Server, error) {
	if strings.TrimSpace(name) == "" || register == nil {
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
	local.ConfigureTrace()

	timeout := time.Duration(c.TimeoutMillis) * time.Millisecond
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

	s := &Server{
		cfg:        c,
		register:   register,
		ready:      parsed.ready,
		options:    opts,
		wrapUp:     wrapUpWait,
		draining:   make(chan struct{}),
		stopSignal: make(chan struct{}),
		stopDone:   make(chan struct{}),
	}
	s.unary = make([]grpc.UnaryServerInterceptor, 0, 1+len(parsed.unary))
	s.unary = append(s.unary, unaryServer(c.MaxConcurrent, timeout, s.isDraining, peers))
	s.unary = append(s.unary, parsed.unary...)
	return s, nil
}

func (s *Server) isDraining() bool {
	if s == nil {
		return false
	}
	if isClosed(s.draining) {
		return true
	}
	if ctxPtr := s.serveCtx.Load(); ctxPtr != nil && (*ctxPtr).Err() != nil {
		return true
	}
	return false
}

func (s *Server) Serve(ctx context.Context) error {
	return s.serve(ctx, func() (net.Listener, error) {
		lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.cfg.ListenOn)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, ErrListen
		}
		return lis, nil
	})
}

func (s *Server) serveWithListener(ctx context.Context, lis net.Listener) error {
	if lis == nil {
		return errors.New("RPC server requires a listener")
	}
	opened := false
	err := s.serve(ctx, func() (net.Listener, error) {
		opened = true
		return lis, nil
	})
	if !opened {
		_ = lis.Close()
	}
	return err
}

func (s *Server) serve(ctx context.Context, open func() (net.Listener, error)) error {
	if s == nil || s.register == nil {
		return errors.New("RPC server is not initialized")
	}
	if ctx == nil {
		return errors.New("RPC server requires a context")
	}
	alreadyStopped, err := s.claimStart(ctx)
	if err != nil {
		return err
	}
	if alreadyStopped {
		return nil
	}
	lis, err := open()
	if err != nil {
		s.markAborted()
		return err
	}
	return s.serveBound(ctx, lis)
}

func (s *Server) claimStart(ctx context.Context) (alreadyStopped bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return false, errors.New("RPC server already started")
	}
	s.started = true
	if s.stopped {
		return true, nil
	}
	if err := ctx.Err(); err != nil {
		s.abortLocked()
		return false, err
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
		close(s.stopSignal)
		close(s.stopDone)
	}
}

func (s *Server) serveBound(ctx context.Context, lis net.Listener) error {
	h := health.NewServer()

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
	healthpb.RegisterHealthServer(g, &readinessHealthServer{base: h, ready: s.ready, draining: s.isDraining})
	s.register(g)

	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		g.Stop()
		_ = lis.Close()
		return nil
	}
	if err := ctx.Err(); err != nil {
		s.abortLocked()
		s.mu.Unlock()
		g.Stop()
		return errors.Join(err, lis.Close())
	}
	if !s.drainAt.IsZero() {
		h.Shutdown()
	}
	s.grpcServer = g
	s.healthServer = h
	serveCtx := ctx
	s.serveCtx.Store(&serveCtx)
	s.mu.Unlock()

	defer func() { _ = lis.Close() }()

	serveDone := make(chan struct{})
	var watcher sync.WaitGroup
	watcher.Go(func() {
		select {
		case <-ctx.Done():
			s.beginDrain()
			if s.wrapUp > 0 {
				timer := time.NewTimer(s.wrapUp)
				select {
				case <-timer.C:
				case <-s.stopSignal:
					timer.Stop()
				case <-serveDone:
					timer.Stop()
					return
				}
			}
			s.Stop()
		case <-s.stopSignal:
		case <-serveDone:
		}
	})

	err := g.Serve(lis)
	close(serveDone)
	s.Stop()
	watcher.Wait()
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
	close(s.stopSignal)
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
	base     *health.Server
	ready    []func(context.Context) bool
	draining func() bool
}

func (h *readinessHealthServer) Check(ctx context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	for _, check := range h.ready {
		if h.draining != nil && h.draining() {
			return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_NOT_SERVING}, nil
		}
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
	if h.draining != nil && h.draining() {
		return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_NOT_SERVING}, nil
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
		if correlation.ValidOperationRef(ref) {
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

func unaryServer(limit int, timeout time.Duration, isDraining func() bool, allowedPeers []string) grpc.UnaryServerInterceptor {
	slots := make(chan struct{}, max(limit, 1))
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (reply any, err error) {
		start := time.Now()
		method := rpcmeta.ParseFullMethod(info.FullMethod)
		spanCtx, span := otel.Tracer(rpcmeta.ScopeName).Start(extractTraceContext(ctx), method.Full,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("rpc.system", "grpc"),
				attribute.String("rpc.service", method.Service),
				attribute.String("rpc.method", method.Name),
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
			obs := serverObservation{
				method:  method,
				code:    code,
				elapsed: time.Since(start),
			}
			if report := access.Load(); report != nil && report.reason != "" {
				obs.callerKind, obs.accessReason = report.kind, report.reason
			}
			obs.opRef, obs.opOutcome = operation.snapshot()
			finishUnary(spanCtx, span, obs)
		}()

		if isDraining != nil && isDraining() {
			MarkUncommitted(ctx)
			return nil, status.Error(codes.Unavailable, "shutting down")
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			MarkUncommitted(ctx)
			return nil, status.Error(codes.ResourceExhausted, "busy")
		}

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

func finishUnary(ctx context.Context, span trace.Span, obs serverObservation) {
	attrs := make([]slog.Attr, 0, 8)
	attrs = append(attrs,
		slog.String("method", obs.method.Full),
		slog.String("code", obs.code.String()),
		slog.Duration("duration", obs.elapsed),
	)
	var extra []attribute.KeyValue
	if obs.accessReason != "" {
		attrs = append(attrs,
			slog.String("caller_kind", obs.callerKind),
			slog.String("access_reason", obs.accessReason),
		)
		extra = append(extra,
			attribute.String("access.caller_kind", obs.callerKind),
			attribute.String("access.reason", obs.accessReason),
		)
	}
	if obs.opRef != "" {
		if correlation.OperationRef(ctx) == "" {
			attrs = append(attrs, slog.String("op_ref", obs.opRef))
		}
		extra = append(extra, attribute.String("operation.ref", obs.opRef))
	}
	if obs.opOutcome != "" {
		attrs = append(attrs, slog.String("op_outcome", obs.opOutcome))
		extra = append(extra, attribute.String("operation.outcome", obs.opOutcome))
	}
	span.SetAttributes(append(extra, attribute.Int("rpc.grpc.status_code", int(obs.code)))...)
	recordServerMetrics(ctx, obs)
	slog.LogAttrs(ctx, slog.LevelInfo, "rpc", attrs...)
}

func authenticatePeer(ctx context.Context, allowedPeers []string) (context.Context, error) {
	if len(allowedPeers) == 0 {
		return ctx, nil
	}
	id, ok := peerIdentity(ctx, allowedPeers)
	if !ok {
		ObserveAccess(ctx, local.CallerService, local.AccessPeerDenied)
		return ctx, rpcmeta.PublicStatus(status.Error(codes.PermissionDenied, "forbidden"))
	}
	return context.WithValue(ctx, identityKey{}, id), nil
}

func peerIdentity(ctx context.Context, allowedPeers []string) (string, bool) {
	p, ok := grpcpeer.FromContext(ctx)
	if !ok {
		return "", false
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return "", false
	}
	return rpctls.MatchPeer(tlsInfo.State, allowedPeers)
}
