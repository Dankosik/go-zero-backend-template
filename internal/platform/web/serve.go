package web

import (
	"context"
	"crypto/tls"
	"errors"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/internal/platform/runtime"
)

var (
	ErrListen = errors.New("listen_failed")
	ErrServe  = errors.New("serve_failed")
)

const (
	headerLimit  = time.Second
	writeReserve = 500 * time.Millisecond
)

func ValidateHTTPS(c local.Server) error {
	if err := c.Validate(); err != nil {
		return err
	}
	const wrapUp = time.Second
	const shutdownPoll = 550 * time.Millisecond
	const cleanup = time.Second
	timeout := time.Duration(c.TimeoutMillis) * time.Millisecond
	setup := wrapUp + 2*min(timeout, headerLimit)
	wait := time.Duration(c.ShutdownWaitMillis) * time.Millisecond
	if wait-shutdownPoll-cleanup < max(setup, timeout+writeReserve) {
		return errors.New("ShutdownWaitMillis cannot cover HTTPS setup, response and cleanup")
	}
	return nil
}

type redactedTransportLog struct{}

func (redactedTransportLog) Write(p []byte) (int, error) {
	logx.Error("http_transport_error")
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

func (s *Server) Serve(startup context.Context) error {
	routes, err := rest.NewServerless(s.Routes)
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler:           http.HandlerFunc(routes.Serve),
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
	if err := startup.Err(); err != nil {
		return err
	}
	if draining() {
		return context.Canceled
	}
	listener, err := (&net.ListenConfig{}).Listen(startup, "tcp", s.config.ListenOn)
	if err != nil {
		return ErrListen
	}
	return serveBound(startup, server, listener)
}

func serveBound(startup context.Context, server *http.Server, listener net.Listener) error {
	stopped := make(chan error, 1)
	proc.AddShutdownListener(func() {
		stopped <- server.Shutdown(context.WithoutCancel(startup))
	})
	if err := startup.Err(); err != nil {
		return errors.Join(err, listener.Close())
	}
	if draining() {
		return errors.Join(context.Canceled, listener.Close())
	}
	var err error
	if server.TLSConfig == nil {
		err = server.Serve(listener)
	} else {
		err = server.ServeTLS(listener, "", "")
	}
	if errors.Is(err, http.ErrServerClosed) {
		return <-stopped
	}
	return errors.Join(ErrServe, server.Shutdown(context.WithoutCancel(startup)))
}
