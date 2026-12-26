package web

import (
	"context"
	"crypto/tls"
	"errors"
	"log"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"example.com/backend/internal/platform/runtime"
)

var (
	ErrListen = errors.New("listen_failed")
	ErrServe  = errors.New("serve_failed")
	// ErrDrainTimeout also matches ErrServe when returned by Serve. Handlers
	// may still be using their dependencies after transport connections close.
	ErrDrainTimeout = errors.New("http_drain_timeout")
)

const (
	headerLimit  = time.Second
	writeReserve = 500 * time.Millisecond
	wrapUp       = time.Second
	shutdownPoll = 550 * time.Millisecond
	// CleanupTimeout is the portion of the shutdown budget reserved for
	// releasing application dependencies after a successful HTTP drain.
	CleanupTimeout = time.Second
)

func ValidateHTTPS(c local.Server) error {
	if err := c.Validate(); err != nil {
		return err
	}
	timeout := time.Duration(c.TimeoutMillis) * time.Millisecond
	setup := wrapUp + 2*min(timeout, headerLimit)
	wait := time.Duration(c.ShutdownWaitMillis) * time.Millisecond
	if wait-shutdownPoll-CleanupTimeout < max(setup, timeout+writeReserve) {
		return errors.New("ShutdownWaitMillis cannot cover HTTPS setup, response and cleanup")
	}
	return nil
}

type redactedTransportLog struct{}

func (redactedTransportLog) Write(p []byte) (int, error) {
	slog.Error("http_transport_error")
	return len(p), nil
}

func configureServer(server *http.Server, c local.Server) {
	timeout := time.Duration(c.TimeoutMillis) * time.Millisecond
	server.ErrorLog = log.New(redactedTransportLog{}, "", 0)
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
		if r.ProtoMajor == 1 && r.ContentLength != 0 && w.Header().Get("Connection") == "close" {
			_ = http.NewResponseController(w).SetReadDeadline(time.Now())
		}
	})
}

func (s *Server) httpServer() *http.Server {
	server := &http.Server{
		Handler:           s,
		ReadHeaderTimeout: min(time.Duration(s.config.TimeoutMillis)*time.Millisecond, headerLimit),
	}
	configureServer(server, s.config)
	if s.identity != nil {
		server.Protocols = new(http.Protocols)
		server.Protocols.SetHTTP1(true)
		server.TLSConfig = &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{*s.identity},
		}
	}
	return server
}

// Serve withdraws readiness and stops admitting requests on cancellation.
// On ErrDrainTimeout, exit the process without closing handler dependencies.
func (s *Server) Serve(ctx context.Context) error {
	if s == nil || s.otel == nil {
		return errors.New("HTTP server is not initialized")
	}
	if ctx == nil {
		return errors.New("HTTP server requires a context")
	}
	server := s.httpServer()
	if err := ctx.Err(); err != nil {
		return err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.config.ListenOn)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return ErrListen
	}
	return s.serveBound(ctx, server, listener, shutdownBudget(s.config))
}

func shutdownBudget(c local.Server) time.Duration {
	timeout := time.Duration(c.TimeoutMillis) * time.Millisecond
	header := min(timeout, headerLimit)
	budget := max(2*header, timeout+writeReserve) + shutdownPoll
	if wait := time.Duration(c.ShutdownWaitMillis) * time.Millisecond; wait > 0 {
		return min(budget, max(writeReserve, wait-wrapUp-CleanupTimeout))
	}
	return budget
}

func shutdownServer(parent context.Context, server *http.Server, budget time.Duration) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), budget)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return errors.Join(ErrServe, ErrDrainTimeout, err, server.Close())
		}
		return errors.Join(ErrServe, err, server.Close())
	}
	return nil
}

func (s *Server) serveBound(ctx context.Context, server *http.Server, listener net.Listener, budget time.Duration) error {
	defer func() { _ = listener.Close() }()
	if err := ctx.Err(); err != nil {
		return errors.Join(err, listener.Close())
	}
	serveCtx := ctx
	s.serveCtx.Store(&serveCtx)
	local.LogRuntime(ctx, "http")

	serveDone := make(chan struct{})
	stopped := make(chan error, 1)
	var watcher sync.WaitGroup
	watcher.Go(func() {
		select {
		case <-ctx.Done():
			if s.wrapUp > 0 {
				timer := time.NewTimer(s.wrapUp)
				select {
				case <-timer.C:
				case <-serveDone:
					timer.Stop()
					return
				}
			}
			stopped <- shutdownServer(ctx, server, budget)
		case <-serveDone:
		}
	})

	var err error
	if server.TLSConfig == nil {
		err = server.Serve(listener)
	} else {
		err = server.ServeTLS(listener, "", "")
	}
	close(serveDone)
	watcher.Wait()

	select {
	case stopErr := <-stopped:
		if stopErr != nil {
			return stopErr
		}
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return ErrServe
	default:
	}
	if stopErr := shutdownServer(ctx, server, budget); stopErr != nil {
		return stopErr
	}
	return ErrServe
}
