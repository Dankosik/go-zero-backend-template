package web

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/regfile"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/otelconfig"
)

type Server struct {
	config   local.Server
	identity *tls.Certificate
	handler  http.Handler
	otel     http.Handler
	slots    chan struct{}
	ready    []func(context.Context) bool
	noStore  bool
	wrapUp   time.Duration
	serveCtx atomic.Pointer[context.Context]
}

type TLS struct {
	CertFile string `yaml:"CertFile"`
	KeyFile  string `yaml:"KeyFile"`
}

var ErrTrust = errors.New("trust_unavailable")

type options struct {
	tls            *TLS
	ready          []func(context.Context) bool
	noStore        bool
	meterProvider  metric.MeterProvider
	tracerProvider trace.TracerProvider
}

type Option func(*options)

func WithTLS(files TLS) Option {
	return func(o *options) {
		o.tls = &files
		o.noStore = true
	}
}

func WithReady(checks ...func(context.Context) bool) Option {
	return func(o *options) {
		for _, check := range checks {
			if check != nil {
				o.ready = append(o.ready, check)
			}
		}
	}
}

func WithNoStore() Option {
	return func(o *options) {
		o.noStore = true
	}
}

func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(o *options) {
		o.meterProvider = mp
	}
}

func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(o *options) {
		o.tracerProvider = tp
	}
}

func parseOptions(opts []Option, noStore bool) options {
	var o options
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if noStore {
		o.noStore = true
	}
	return o
}

func validateBase(cfg local.Server, handler http.Handler, hasTLS bool) error {
	if hasTLS {
		if err := ValidateHTTPS(cfg); err != nil {
			return err
		}
	} else if err := cfg.Validate(); err != nil {
		return err
	}
	if handler == nil {
		return errors.New("HTTP server requires a handler")
	}
	return nil
}

func checkAuthStartup(ctx context.Context, middleware func(http.Handler) http.Handler, ready func(context.Context) bool) error {
	if ctx == nil || middleware == nil || ready == nil {
		return ErrTrust
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	usable := ready(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	if !usable {
		return ErrTrust
	}
	return nil
}

func New(cfg local.Server, handler http.Handler, opts ...Option) (*Server, error) {
	o := parseOptions(opts, false)
	if err := validateBase(cfg, handler, o.tls != nil); err != nil {
		return nil, err
	}
	var identity *tls.Certificate
	if o.tls != nil {
		cert, err := loadServerCert(*o.tls)
		if err != nil {
			return nil, err
		}
		identity = cert
	}
	return finishServer(cfg, handler, identity, nil, nil, o), nil
}

func NewWithAuth(
	ctx context.Context,
	cfg local.Server,
	handler http.Handler,
	middleware func(http.Handler) http.Handler,
	ready func(context.Context) bool,
	opts ...Option,
) (*Server, error) {
	o := parseOptions(opts, true)
	if err := validateBase(cfg, handler, o.tls != nil); err != nil {
		return nil, err
	}
	if err := checkAuthStartup(ctx, middleware, ready); err != nil {
		return nil, err
	}
	var identity *tls.Certificate
	if o.tls != nil {
		cert, err := loadServerCert(*o.tls)
		if err != nil {
			return nil, err
		}
		identity = cert
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return finishServer(cfg, handler, identity, middleware, ready, o), nil
}

func finishServer(
	cfg local.Server,
	handler http.Handler,
	identity *tls.Certificate,
	authMiddleware func(http.Handler) http.Handler,
	authReady func(context.Context) bool,
	o options,
) *Server {
	ready := make([]func(context.Context) bool, 0, len(o.ready)+1)
	if authReady != nil {
		ready = append(ready, authReady)
	}
	ready = append(ready, o.ready...)

	appHandler := handler
	if authMiddleware != nil {
		appHandler = authMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if captured, ok := r.Context().Value(routeCaptureKey{}).(*string); ok {
				defer func() {
					if r.Pattern != "" {
						*captured = r.Pattern
					}
				}()
			}
			handler.ServeHTTP(w, r)
		}))
	}

	otelconfig.ConfigureTrace()
	s := &Server{
		config:   cfg,
		identity: identity,
		handler:  appHandler,
		slots:    make(chan struct{}, max(cfg.MaxConcurrent, 1)),
		ready:    ready,
		noStore:  o.noStore,
		wrapUp:   wrapUp,
	}
	otelOpts := []otelhttp.Option{
		otelhttp.WithPropagators(propagation.TraceContext{}),
		otelhttp.WithRouteTracking(),
	}
	if o.meterProvider != nil {
		otelOpts = append(otelOpts, otelhttp.WithMeterProvider(o.meterProvider))
	}
	if o.tracerProvider != nil {
		otelOpts = append(otelOpts, otelhttp.WithTracerProvider(o.tracerProvider))
	}
	s.otel = otelhttp.NewHandler(otelhttp.RouteMiddleware(http.HandlerFunc(s.handle)), "", otelOpts...)
	return s
}

func loadServerCert(files TLS) (*tls.Certificate, error) {
	const maxTLSFileBytes = 4 << 20
	certPEM, err := regfile.Read(files.CertFile, maxTLSFileBytes)
	if err != nil {
		return nil, ErrTrust
	}
	keyPEM, err := regfile.Read(files.KeyFile, maxTLSFileBytes)
	if err != nil {
		return nil, ErrTrust
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, ErrTrust
	}
	leaf, now := cert.Leaf, time.Now()
	if leaf == nil || now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) ||
		(len(leaf.ExtKeyUsage) > 0 || len(leaf.UnknownExtKeyUsage) > 0) &&
			!slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageServerAuth) && !slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageAny) {
		return nil, ErrTrust
	}
	return &cert, nil
}

type (
	requestKey      struct{}
	routeCaptureKey struct{}
)

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s == nil || s.otel == nil {
		Problem(w, http.StatusInternalServerError)
		return
	}
	w.Header().Del("Tracestate")
	obsReq := &http.Request{
		Method:     standardHTTPMethod(r.Method),
		Proto:      r.Proto,
		ProtoMajor: r.ProtoMajor,
		ProtoMinor: r.ProtoMinor,
		TLS:        r.TLS,
		URL:        &url.URL{},
		Body:       http.NoBody,
	}
	if tp := r.Header.Get("Traceparent"); tp != "" {
		obsReq.Header = http.Header{"Traceparent": {tp}}
	}
	ctx := context.WithValue(r.Context(), requestKey{}, r)
	s.otel.ServeHTTP(w, obsReq.WithContext(ctx))
}

func (s *Server) handle(w http.ResponseWriter, obsReq *http.Request) {
	start := time.Now()
	ctx := obsReq.Context()
	orig, _ := ctx.Value(requestKey{}).(*http.Request)
	var capturedPattern string
	ctx = context.WithValue(ctx, routeCaptureKey{}, &capturedPattern)
	r := orig.WithContext(ctx)
	labeler, _ := otelhttp.LabelerFromContext(ctx)
	rw := &response{
		ResponseWriter: w,
		labeler:        labeler,
		traceparent:    correlation.Traceparent(ctx),
		noStore:        s.noStore,
		unreadBody:     r.ProtoMajor == 1 && r.ContentLength != 0,
	}
	var (
		probeRoute  string
		interrupted error
	)
	defer func() {
		panicked := recover() != nil
		route := resolveRoute(probeRoute, capturedPattern, r.Pattern)
		if finishObservation(obsReq, rw, route, start, interrupted, panicked) {
			panic(http.ErrAbortHandler)
		}
	}()

	if isExactProbe(r, "/livez") {
		probeRoute = "/livez"
		rw.WriteHeader(http.StatusOK)
		return
	}
	if isExactProbe(r, "/readyz") {
		probeRoute = "/readyz"
		s.serveReady(rw, r, &interrupted)
		return
	}
	s.serveApp(rw, r, &interrupted)
}

func (s *Server) acquireSlot(w http.ResponseWriter) (func(), bool) {
	if s.isDraining() {
		Problem(w, http.StatusServiceUnavailable)
		return nil, false
	}
	select {
	case s.slots <- struct{}{}:
		return func() { <-s.slots }, true
	default:
		Problem(w, http.StatusServiceUnavailable)
		return nil, false
	}
}

func (s *Server) serveReady(w http.ResponseWriter, r *http.Request, interrupted *error) {
	release, ok := s.acquireSlot(w)
	if !ok {
		return
	}
	defer release()
	ctx, cancel := context.WithTimeout(r.Context(), 250*time.Millisecond)
	defer cancel()
	for _, check := range s.ready {
		if !check(ctx) || ctx.Err() != nil {
			*interrupted = r.Context().Err()
			Problem(w, http.StatusServiceUnavailable)
			return
		}
	}
	if ctx.Err() != nil || s.isDraining() {
		*interrupted = r.Context().Err()
		Problem(w, http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) serveApp(w http.ResponseWriter, r *http.Request, interrupted *error) {
	release, ok := s.acquireSlot(w)
	if !ok {
		return
	}
	defer release()
	req := r
	timeout := time.Duration(s.config.TimeoutMillis) * time.Millisecond
	if deadline, ok := r.Context().Deadline(); !ok || time.Until(deadline) > timeout {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		req = r.WithContext(ctx)
	}
	defer func() {
		if r.Pattern == "" && req.Pattern != "" {
			r.Pattern = req.Pattern
		}
		*interrupted = req.Context().Err()
	}()
	s.handler.ServeHTTP(w, req)
}

func isExactProbe(r *http.Request, target string) bool {
	return r.Method == http.MethodGet && r.URL.Path == target && r.URL.EscapedPath() == target
}

func CloseUnread(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor == 1 && r.ContentLength != 0 {
		w.Header().Set("Connection", "close")
	}
}

func (s *Server) isDraining() bool {
	if s == nil {
		return false
	}
	ctxPtr := s.serveCtx.Load()
	return ctxPtr != nil && (*ctxPtr).Err() != nil
}

func standardHTTPMethod(method string) string {
	switch method {
	case http.MethodConnect, http.MethodDelete, http.MethodGet, http.MethodHead,
		http.MethodOptions, http.MethodPatch, http.MethodPost, http.MethodPut, http.MethodTrace:
		return method
	default:
		return ""
	}
}

func logMethod(method string) string {
	if method == "" {
		return "_OTHER"
	}
	return method
}

func spanMethodName(method string) string {
	if method == "" {
		return "HTTP"
	}
	return method
}

func resolveRoute(probe, captured, direct string) string {
	if probe != "" {
		return probe
	}
	for _, candidate := range []string{captured, direct} {
		if idx := strings.IndexByte(candidate, '/'); idx >= 0 {
			return candidate[idx:]
		}
	}
	return "unmatched"
}

type response struct {
	http.ResponseWriter
	labeler       *otelhttp.Labeler
	status        int
	code          string
	traceparent   string
	noStore       bool
	unreadBody    bool
	informational bool
	writeFailed   bool
	discardBody   bool
}

func (w *response) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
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

func (w *response) setErrorCode(code string) {
	if w.status != 0 || w.code != "" || code == "" {
		return
	}
	w.code = code
	if w.labeler != nil {
		w.labeler.Add(semconv.ErrorTypeKey.String(code))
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
	if (status == http.StatusNotFound || status == http.StatusMethodNotAllowed) &&
		w.Header().Get("Content-Type") == "text/plain; charset=utf-8" &&
		w.Header().Get("X-Content-Type-Options") == "nosniff" {
		w.Header().Del("X-Content-Type-Options")
		Problem(w, status)
		w.discardBody = true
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
	if w.discardBody {
		return len(body), nil
	}
	if w.status == 0 {
		if _, hasType := w.Header()["Content-Type"]; !hasType && len(body) > 0 {
			w.Header().Set("Content-Type", http.DetectContentType(body))
		}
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

func finishObservation(obsReq *http.Request, rw *response, route string, start time.Time, interrupted error, panicked bool) bool {
	ctx := obsReq.Context()
	span := trace.SpanFromContext(ctx)
	if route != "unmatched" {
		obsReq.Pattern = route
	} else {
		if rw.labeler != nil {
			rw.labeler.Add(semconv.HTTPRoute(route))
		}
		span.SetAttributes(semconv.HTTPRoute(route))
		span.SetName(spanMethodName(obsReq.Method) + " " + route)
	}
	abort := panicked && rw.status != 0
	if rw.status == 0 {
		if panicked || interrupted != nil {
			clear(rw.Header())
			Problem(rw, http.StatusInternalServerError)
		} else {
			rw.WriteHeader(http.StatusOK)
		}
	}
	elapsed := time.Since(start)
	attrs := make([]slog.Attr, 0, 8)
	attrs = append(attrs,
		slog.String("method", logMethod(obsReq.Method)),
		slog.String("route", route),
		slog.Int("status", rw.status),
		slog.Duration("duration", elapsed),
		slog.Bool("panic", panicked),
		slog.Bool("write_failed", rw.writeFailed),
	)
	if interrupted != nil && rw.status != http.StatusRequestTimeout {
		attrs = append(attrs, slog.String("context", interrupted.Error()))
	}
	if rw.code != "" {
		attrs = append(attrs, slog.String("code", rw.code))
		span.SetAttributes(semconv.ErrorTypeKey.String(rw.code))
	}
	if abort {
		span.SetStatus(codes.Error, "panic")
	}
	slog.LogAttrs(ctx, slog.LevelInfo, "http request", attrs...)
	return abort
}
