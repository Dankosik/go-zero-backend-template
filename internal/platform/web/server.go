package web

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path"
	"slices"
	"time"

	"example.com/backend/internal/platform/local"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/core/syncx"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/handler"
	"github.com/zeromicro/go-zero/rest/httpx"
	"github.com/zeromicro/go-zero/rest/router"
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
	wrap := handler.TraceHandler(rt.name, route)
	routeURL := &url.URL{Path: route}
	routeFields := []logx.LogField{logx.Field("method", method), logx.Field("route", route)}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rw, ok := w.(*routeWriter); ok {
			w = rw.ResponseWriter
		}
		safe := sanitizedTraceRequest(method, routeURL, r)
		wrap(http.HandlerFunc(func(w http.ResponseWriter, traced *http.Request) {
			ctx := logx.ContextWithFields(traced.Context(), routeFields...)
			next.ServeHTTP(w, r.WithContext(ctx))
		})).ServeHTTP(w, safe)
	})
}

func sanitizedTraceRequest(method string, route *url.URL, r *http.Request) *http.Request {
	safe := &http.Request{
		Method: method, URL: route, RequestURI: route.Path,
		ProtoMajor: r.ProtoMajor, ProtoMinor: r.ProtoMinor, TLS: r.TLS,
	}
	if parent := r.Header.Values("Traceparent"); len(parent) > 0 {
		safe.Header = http.Header{"Traceparent": parent}
	}
	return safe.WithContext(r.Context())
}

type Server struct {
	Routes   *rest.Server
	config   local.Server
	identity *tls.Certificate
}

type TLS struct {
	CertFile string
	KeyFile  string
}

type Verifier struct {
	Ready        func(context.Context) bool
	Authenticate func(*http.Request) (*http.Request, error)
}

var ErrTrust = errors.New("trust_unavailable")

func New(name string, c local.Config, ready func(context.Context) bool) (*Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return newServer(rest.RestConf{ServiceConf: c.Service(name)}, c.Server(), nil, nil, ready)
}

func NewProtected(ctx context.Context, name string, c local.Server, files TLS, verifier Verifier, ready func(context.Context) bool) (*Server, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := ValidateHTTPS(c); err != nil {
		return nil, err
	}
	if verifier.Ready == nil || verifier.Authenticate == nil {
		return nil, ErrTrust
	}
	usable := verifier.Ready(ctx)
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
	leaf, now := cert.Leaf, time.Now()
	if err != nil || leaf == nil || now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) ||
		len(leaf.ExtKeyUsage) > 0 && !slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageServerAuth) && !slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageAny) {
		return nil, ErrTrust
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conf := rest.RestConf{ServiceConf: c.Service(name), CertFile: files.CertFile, KeyFile: files.KeyFile}
	return newServer(conf, c, &cert, &verifier, ready)
}

func newServer(sc rest.RestConf, c local.Server, identity *tls.Certificate, verifier *Verifier, ready func(context.Context) bool) (*Server, error) {
	address := netip.MustParseAddrPort(c.ListenOn)
	admission := admit(c, verifier)
	onMiss := observe
	if verifier != nil {
		onMiss = admission
	}
	routes := sanitizedTraceRouter{Router: router.NewRouter(), name: sc.Name}
	routes.notAllowed = routes.trace("OTHER", "method_not_allowed", onMiss(failure(http.StatusMethodNotAllowed)))
	routes.SetNotFoundHandler(routes.trace("OTHER", "not_found", onMiss(failure(http.StatusNotFound))))
	sc.Host = address.Addr().String()
	sc.Port = int(address.Port())
	sc.Middlewares = rest.MiddlewaresConf{Metrics: true, Prometheus: true}
	server, err := rest.NewServer(sc, rest.WithRouter(routes))
	if err != nil {
		return nil, err
	}
	local.RedactTraceErrors()
	server.Use(admission)
	server.AddRoutes([]rest.Route{
		{Method: http.MethodGet, Path: "/livez", Handler: func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}},
		{Method: http.MethodGet, Path: "/readyz", Handler: func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), 250*time.Millisecond)
			defer cancel()
			if verifier != nil && !verifier.Ready(ctx) || ready != nil && !ready(ctx) || ctx.Err() != nil || draining() {
				Problem(w, http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		}},
	})
	return &Server{Routes: server, config: c, identity: identity}, nil
}

type transportLog struct{}

func (transportLog) Write(p []byte) (int, error) {
	logx.Error("http_transport_error")
	return len(p), nil
}

func configureServer(server *http.Server, c local.Server) {
	timeout := time.Duration(c.TimeoutMillis) * time.Millisecond
	server.ErrorLog = log.New(transportLog{}, "", 0)
	server.ReadHeaderTimeout = min(timeout, headerLimit)
	server.ReadTimeout = timeout
	server.WriteTimeout = timeout + writeReserve
	server.IdleTimeout = 30 * time.Second
	server.MaxHeaderBytes = 16 << 10
	server.MaxHeaderValueCount = 100
	server.DisableGeneralOptionsHandler = true
	router := server.Handler
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		if r.ContentLength != 0 {
			deadline, _ := ctx.Deadline()
			_ = http.NewResponseController(w).SetReadDeadline(deadline)
		}
		r.Header.Del("Traceparent")
		r.Header.Del("Tracestate")
		r.Header.Del("Baggage")
		router.ServeHTTP(w, r.WithContext(ctx))
	})
}

func failure(status int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if status != http.StatusMethodNotAllowed {
			w.Header().Del("Allow")
		}
		Problem(w, status)
	}
}

func draining() bool {
	select {
	case <-proc.Done():
		return true
	default:
		return false
	}
}

func (v Verifier) protect(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		authenticated, err := v.Authenticate(r)
		switch {
		case errors.Is(err, ErrTrust):
			failure(http.StatusServiceUnavailable)(w, r)
		case err != nil:
			failure(http.StatusInternalServerError)(w, r)
		case authenticated == nil:
			w.Header().Set("WWW-Authenticate", "Bearer")
			failure(http.StatusUnauthorized)(w, r)
		default:
			next(w, authenticated)
		}
	}
}

func admit(c local.Server, verifier *Verifier) rest.Middleware {
	limit := syncx.NewLimit(c.MaxConcurrent)
	timeout := time.Duration(c.TimeoutMillis) * time.Millisecond
	reject := observe(failure(http.StatusServiceUnavailable))
	return func(next http.HandlerFunc) http.HandlerFunc {
		probe := observe(next)
		serve := probe
		if verifier != nil {
			serve = observe(verifier.protect(next))
		}
		return func(w http.ResponseWriter, r *http.Request) {
			var getPath string
			if r.Method == http.MethodGet {
				getPath = path.Clean(r.URL.Path)
			}
			if getPath == "/livez" {
				probe(w, r)
				return
			}
			if draining() || !limit.TryBorrow() {
				reject(w, r)
				return
			}
			defer limit.Return()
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

func (w *response) prepareFinal() {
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

func observe(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		w.Header().Del("Tracestate")
		rw := &response{ResponseWriter: w, unreadBody: r.ProtoMajor == 1 && r.ContentLength != 0}
		defer func() {
			panicked := recover() != nil
			abort := panicked && rw.status != 0
			interrupted := r.Context().Err()
			if rw.status == 0 {
				if panicked || interrupted != nil {
					clear(w.Header())
					Problem(rw, http.StatusInternalServerError)
				} else {
					rw.WriteHeader(http.StatusOK)
				}
			}
			logger := logx.WithContext(r.Context()).WithDuration(time.Since(start))
			if interrupted != nil && rw.status != http.StatusRequestTimeout {
				logger = logger.WithFields(logx.Field("context", interrupted.Error()))
			}
			if rw.code != "" {
				logger = logger.WithFields(logx.Field("code", rw.code))
			}
			logger.Infow("http request", logx.Field("status", rw.status), logx.Field("panic", panicked), logx.Field("write_failed", rw.writeFailed))
			if abort {
				panic(http.ErrAbortHandler)
			}
		}()
		next(rw, r)
	}
}
