package web

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/rest"
)

var (
	ErrListen = errors.New("listen_failed")
	ErrServe  = errors.New("serve_failed")
)

func Startup(timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	go func() {
		select {
		case <-proc.Done():
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

func (s *Server) Serve(startup context.Context) error {
	routes, err := rest.NewServerless(s.Routes)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: http.HandlerFunc(routes.Serve)}
	Options(s.config)(server)
	if s.identity != nil {
		server.TLSConfig = &tls.Config{
			MinVersion:   tls.VersionTLS13,
			Certificates: []tls.Certificate{*s.identity},
		}
	}
	if draining() {
		return context.Canceled
	}
	listener, err := (&net.ListenConfig{}).Listen(startup, "tcp", s.config.ListenOn)
	if err != nil {
		return ErrListen
	}
	stopped := make(chan error, 1)
	proc.AddShutdownListener(func() {
		stopped <- server.Shutdown(context.Background())
	})
	if startup.Err() != nil || draining() {
		return errors.Join(context.Canceled, listener.Close())
	}
	if s.identity == nil {
		err = server.Serve(listener)
	} else {
		err = server.ServeTLS(listener, "", "")
	}
	if errors.Is(err, http.ErrServerClosed) {
		return <-stopped
	}
	return errors.Join(ErrServe, server.Shutdown(context.Background()))
}
