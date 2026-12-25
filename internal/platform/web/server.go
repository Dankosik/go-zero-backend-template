package web

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"os"
	"path"
	"slices"
	"sync/atomic"
	"time"

	"github.com/zeromicro/go-zero/core/service"
	zerotrace "github.com/zeromicro/go-zero/core/trace"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/httpx"
	"github.com/zeromicro/go-zero/rest/router"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/correlation"
)

type sanitizedTraceRouter struct {
	httpx.Router
	name       string
	notAllowed http.Handler
}

type routeWriter struct {
	http.ResponseWriter
	notAllowed bool
}

func (w *routeWriter) WriteHeader(status int) {
	if status == http.StatusMethodNotAllowed {
		w.notAllowed = true
		return
	}
	w.ResponseWriter.WriteHeader(status)
}

func (rt sanitizedTraceRouter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rw := &routeWriter{ResponseWriter: w}
	rt.Router.ServeHTTP(rw, r)
	if rw.notAllowed {
		rt.notAllowed.ServeHTTP(w, r)
	}
}

func (rt sanitizedTraceRouter) Handle(method, route string, next http.Handler) error {
	return rt.Router.Handle(method, route, rt.trace(method, route, next))
}

func (rt sanitizedTraceRouter) trace(method, route string, next http.Handler) http.Handler {
	info := routeInfo{method: method, route: route}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rw, ok := w.(*routeWriter); ok {
			w = rw.ResponseWriter
		}
		parentCtx := r.Context()
		if tp := r.Header.Get("Traceparent"); tp != "" {
			parentCtx = (propagation.TraceContext{}).Extract(parentCtx, propagation.MapCarrier{"traceparent": tp})
		}
		proto := fmt.Sprintf("%d.%d", r.ProtoMajor, r.ProtoMinor)
		spanCtx, span := otel.Tracer(webScopeName).Start(parentCtx, route,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				semconv.ServiceName(rt.name),
				semconv.HTTPRequestMethodKey.String(method),
				semconv.HTTPRoute(route),
				semconv.NetworkProtocolVersion(proto),
			),
		)
		defer span.End()
		if value := correlation.Traceparent(spanCtx); value != "" {
			w.Header().Set("Traceparent", value)
		}
		ctx := context.WithValue(spanCtx, routeInfoKey{}, info)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

type Server struct {
	Routes   *rest.Server
	config   local.Server
	identity *tls.Certificate
	noStore  bool
	wrapUp   time.Duration
	draining atomic.Bool
	serveCtx atomic.Pointer[context.Context]
}

type TLS struct {
	CertFile string `yaml:"CertFile"`
	KeyFile  string `yaml:"KeyFile"`
}

type Auth struct {
	Ready      func(context.Context) bool
	Middleware rest.Middleware
}

var (
	ErrTrust                 = errors.New("trust_unavailable")
	ErrInvalidDegradedReason = errors.New("invalid_degraded_reason")
)

type DegradedReason struct {
	code string
}

func ParseDegradedReason(code string) (DegradedReason, error) {
	if !local.ValidDegradedReason(code) {
		return DegradedReason{}, ErrInvalidDegradedReason
	}
	return DegradedReason{code: code}, nil
}

func MustDegradedReason(code string) DegradedReason {
	reason, err := ParseDegradedReason(code)
	if err != nil {
		panic(err)
	}
	return reason
}

func (r DegradedReason) String() string {
	return r.code
}

func restServiceConf(name, mode string) service.ServiceConf {
	return service.ServiceConf{
		Name:      name,
		Mode:      mode,
		Telemetry: zerotrace.Config{Disabled: true},
	}
}

func New(name string, c local.Config, ready func(context.Context) bool) (*Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return newServer(rest.RestConf{ServiceConf: restServiceConf(name, service.DevMode)}, c.Server(), nil, false, nil, ready)
}

func NewNoStore(name string, c local.Config, ready func(context.Context) bool) (*Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return newServer(rest.RestConf{ServiceConf: restServiceConf(name, service.DevMode)}, c.Server(), nil, true, nil, ready)
}

func NewProtected(ctx context.Context, name string, c local.Server, files TLS, auth Auth, ready func(context.Context) bool) (*Server, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := ValidateHTTPS(c); err != nil {
		return nil, err
	}
	if auth.Ready == nil || auth.Middleware == nil {
		return nil, ErrTrust
	}
	usable := auth.Ready(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !usable {
		return nil, ErrTrust
	}
	for _, file := range []string{files.CertFile, files.KeyFile} {
		if info, err := os.Stat(file); err != nil || !info.Mode().IsRegular() {
			return nil, ErrTrust
		}
	}
	cert, err := tls.LoadX509KeyPair(files.CertFile, files.KeyFile)
	if err != nil {
		return nil, ErrTrust
	}
	leaf, now := cert.Leaf, time.Now()
	if now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) ||
		len(leaf.ExtKeyUsage) > 0 && !slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageServerAuth) && !slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageAny) {
		return nil, ErrTrust
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conf := rest.RestConf{ServiceConf: restServiceConf(name, service.ProMode), CertFile: files.CertFile, KeyFile: files.KeyFile}
	return newServer(conf, c, &cert, true, auth.Middleware, func(ctx context.Context) bool {
		return auth.Ready(ctx) && (ready == nil || ready(ctx))
	})
}

func newServer(sc rest.RestConf, c local.Server, identity *tls.Certificate, noStore bool, authenticate rest.Middleware, ready func(context.Context) bool) (*Server, error) {
	address, err := netip.ParseAddrPort(c.ListenOn)
	if err != nil {
		return nil, err
	}
	s := &Server{config: c, identity: identity, noStore: noStore, wrapUp: wrapUp}
	admission := s.admit(authenticate)
	onMiss := s.observe
	if authenticate != nil {
		onMiss = admission
	}
	routes := sanitizedTraceRouter{Router: router.NewRouter(), name: sc.Name}
	routes.notAllowed = routes.trace("OTHER", "method_not_allowed", onMiss(failure(http.StatusMethodNotAllowed)))
	routes.SetNotFoundHandler(routes.trace("OTHER", "not_found", onMiss(failure(http.StatusNotFound))))
	sc.Host = address.Addr().String()
	sc.Port = int(address.Port())
	sc.Middlewares = rest.MiddlewaresConf{}
	server, err := rest.NewServer(sc, rest.WithRouter(routes))
	if err != nil {
		return nil, err
	}
	local.ConfigureTrace()
	server.Use(admission)
	server.AddRoutes([]rest.Route{
		{Method: http.MethodGet, Path: "/livez", Handler: func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}},
		{Method: http.MethodGet, Path: "/readyz", Handler: func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), 250*time.Millisecond)
			defer cancel()
			if ready != nil && !ready(ctx) || ctx.Err() != nil || s.isDraining() {
				Problem(w, http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		}},
	})
	s.Routes = server
	return s, nil
}

func IsHealthProbe(r *http.Request) bool {
	escaped := r.URL.EscapedPath()
	return r.Method == http.MethodGet && (escaped == "/livez" || escaped == "/readyz")
}

func CloseUnread(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor == 1 && r.ContentLength != 0 {
		w.Header().Set("Connection", "close")
	}
}

func failure(status int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if status != http.StatusMethodNotAllowed {
			w.Header().Del("Allow")
		}
		Problem(w, status)
	}
}

func (s *Server) isDraining() bool {
	if s == nil {
		return false
	}
	if s.draining.Load() {
		return true
	}
	if ctxPtr := s.serveCtx.Load(); ctxPtr != nil && (*ctxPtr).Err() != nil {
		return true
	}
	return false
}

func (s *Server) admit(authenticate rest.Middleware) rest.Middleware {
	slots := make(chan struct{}, max(s.config.MaxConcurrent, 1))
	timeout := time.Duration(s.config.TimeoutMillis) * time.Millisecond
	reject := s.observe(failure(http.StatusServiceUnavailable))
	return func(next http.HandlerFunc) http.HandlerFunc {
		probe := s.observe(next)
		serve := probe
		if authenticate != nil {
			serve = s.observe(authenticate(next))
		}
		return func(w http.ResponseWriter, r *http.Request) {
			var getPath string
			if r.Method == http.MethodGet && (authenticate == nil || IsHealthProbe(r)) {
				getPath = path.Clean(r.URL.Path)
			}
			if getPath == "/livez" {
				probe(w, r)
				return
			}
			if s.isDraining() {
				reject(w, r)
				return
			}
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
			default:
				reject(w, r)
				return
			}
			if deadline, ok := r.Context().Deadline(); !ok || time.Until(deadline) > timeout {
				ctx, cancel := context.WithTimeout(r.Context(), timeout)
				defer cancel()
				r = r.WithContext(ctx)
			}
			if getPath == "/readyz" {
				probe(w, r)
				return
			}
			serve(w, r)
		}
	}
}

type response struct {
	http.ResponseWriter
	status        int
	code          string
	traceparent   string
	accessKind    string
	accessReason  string
	opRef         string
	opOutcome     string
	degraded      string
	noStore       bool
	unreadBody    bool
	informational bool
	writeFailed   bool
}

func observedResponse(w http.ResponseWriter) *response {
	for {
		switch v := w.(type) {
		case *response:
			return v
		case interface{ Unwrap() http.ResponseWriter }:
			w = v.Unwrap()
		default:
			return nil
		}
	}
}

func ObserveAccess(w http.ResponseWriter, callerKind local.CallerKind, reason local.AccessReason) {
	if rw := observedResponse(w); rw != nil && rw.status == 0 {
		kind, normalized, ok := local.NormalizeAccess(callerKind, reason)
		if !ok {
			rw.accessKind, rw.accessReason = "", ""
			return
		}
		rw.accessKind, rw.accessReason = string(kind), string(normalized)
	}
}

func ObserveOperation(w http.ResponseWriter, ref string, outcome local.OperationOutcome) {
	rw := observedResponse(w)
	if rw == nil || rw.status != 0 {
		return
	}
	if ref != "" {
		if correlation.ValidOperationRef(ref) {
			rw.opRef = ref
		} else {
			rw.opRef = ""
		}
	}
	if outcome != "" {
		if local.ValidOperationOutcome(outcome) {
			rw.opOutcome = string(outcome)
		} else {
			rw.opOutcome = ""
		}
	}
}

func ObserveDegraded(w http.ResponseWriter, reason DegradedReason) {
	if rw := observedResponse(w); rw != nil && rw.status == 0 {
		if local.ValidDegradedReason(reason.code) {
			rw.degraded = reason.code
		} else {
			rw.degraded = ""
		}
	}
}

func (w *response) prepareFinal() {
	if w.traceparent != "" && w.Header().Get("Traceparent") == "" {
		w.Header().Set("Traceparent", w.traceparent)
	}
	if w.noStore {
		w.Header().Set("Cache-Control", "no-store")
	}
	if w.unreadBody {
		w.Header().Set("Connection", "close")
	}
}

func (w *response) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	if status < http.StatusOK && status != http.StatusSwitchingProtocols {
		w.ResponseWriter.WriteHeader(status)
		w.informational = true
		return
	}
	if status >= 400 && status != http.StatusMethodNotAllowed {
		w.Header().Del("Allow")
	}
	if status >= 400 && status != http.StatusUnauthorized {
		w.Header().Del("WWW-Authenticate")
	}
	w.prepareFinal()
	w.ResponseWriter.WriteHeader(status)
	w.status = status
}

func (w *response) Write(body []byte) (int, error) {
	if w.status == 0 {
		if w.informational {
			w.WriteHeader(http.StatusOK)
		} else {
			w.prepareFinal()
			w.status = http.StatusOK
		}
	}
	n, err := w.ResponseWriter.Write(body)
	if err != nil || n != len(body) {
		w.writeFailed = true
	}
	return n, err
}

func (w *response) FlushError() error {
	if !supportsFlush(w.ResponseWriter) {
		return http.ErrNotSupported
	}
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	err := http.NewResponseController(w.ResponseWriter).Flush()
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		w.writeFailed = true
	}
	return err
}

func supportsFlush(w http.ResponseWriter) bool {
	for {
		switch v := w.(type) {
		case interface{ FlushError() error }, http.Flusher:
			return true
		case interface{ Unwrap() http.ResponseWriter }:
			w = v.Unwrap()
		default:
			return false
		}
	}
}

func (s *Server) observe(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		w.Header().Del("Tracestate")
		rw := &response{
			ResponseWriter: w,
			traceparent:    correlation.Traceparent(r.Context()),
			noStore:        s.noStore,
			unreadBody:     r.ProtoMajor == 1 && r.ContentLength != 0,
		}
		defer func(ctx context.Context) {
			panicked := recover() != nil
			if finishObservation(ctx, w, rw, start, panicked) {
				panic(http.ErrAbortHandler)
			}
		}(r.Context())
		next(rw, r)
	}
}

func finishObservation(ctx context.Context, w http.ResponseWriter, rw *response, start time.Time, panicked bool) bool {
	abort := panicked && rw.status != 0
	interrupted := ctx.Err()
	if rw.status == 0 {
		if panicked || interrupted != nil {
			clear(w.Header())
			Problem(rw, http.StatusInternalServerError)
		} else {
			rw.WriteHeader(http.StatusOK)
		}
	}
	elapsed := time.Since(start)
	info, _ := ctx.Value(routeInfoKey{}).(routeInfo)
	attrs, spanAttrs := buildObservationFields(ctx, info, rw, interrupted, elapsed, panicked)
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(spanAttrs...)
	if rw.status >= http.StatusInternalServerError {
		desc := rw.code
		if desc == "" {
			desc = http.StatusText(rw.status)
		}
		span.SetStatus(otelcodes.Error, desc)
	}
	recordHTTPMetrics(ctx, info, rw, elapsed)
	slog.LogAttrs(ctx, slog.LevelInfo, "http request", attrs...)
	return abort
}

func buildObservationFields(ctx context.Context, info routeInfo, rw *response, interrupted error, elapsed time.Duration, panicked bool) ([]slog.Attr, []attribute.KeyValue) {
	attrs := make([]slog.Attr, 0, 12)
	attrs = append(attrs,
		slog.String("method", info.method),
		slog.String("route", info.route),
		slog.Int("status", rw.status),
		slog.Duration("duration", elapsed),
		slog.Bool("panic", panicked),
		slog.Bool("write_failed", rw.writeFailed),
	)
	if interrupted != nil && rw.status != http.StatusRequestTimeout {
		attrs = append(attrs, slog.String("context", interrupted.Error()))
	}
	spanAttrs := []attribute.KeyValue{
		semconv.HTTPResponseStatusCode(rw.status),
	}
	if rw.code != "" {
		attrs = append(attrs, slog.String("code", rw.code))
		spanAttrs = append(spanAttrs, semconv.ErrorTypeKey.String(rw.code))
	}
	if rw.accessReason != "" {
		attrs = append(attrs,
			slog.String("caller_kind", rw.accessKind),
			slog.String("access_reason", rw.accessReason),
		)
		spanAttrs = append(spanAttrs,
			attribute.String("access.caller_kind", rw.accessKind),
			attribute.String("access.reason", rw.accessReason),
		)
	}
	if rw.opRef != "" {
		if correlation.OperationRef(ctx) == "" {
			attrs = append(attrs, slog.String("op_ref", rw.opRef))
		}
		spanAttrs = append(spanAttrs, attribute.String("operation.ref", rw.opRef))
	}
	if rw.opOutcome != "" {
		attrs = append(attrs, slog.String("op_outcome", rw.opOutcome))
		spanAttrs = append(spanAttrs, attribute.String("operation.outcome", rw.opOutcome))
	}
	if rw.degraded != "" {
		attrs = append(attrs, slog.String("degraded", rw.degraded))
		spanAttrs = append(spanAttrs, attribute.String("http.response.degraded", rw.degraded))
	}
	return attrs, spanAttrs
}
