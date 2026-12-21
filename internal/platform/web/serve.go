package web

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"

	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/rest"
)

var (
	ErrListen = errors.New("listen_failed")
	ErrServe  = errors.New("serve_failed")
)

func (s *Server) Serve(startup context.Context) error {
	routes, err := rest.NewServerless(s.Routes)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: http.HandlerFunc(routes.Serve)}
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
	stopped := make(chan error, 1)
	proc.AddShutdownListener(func() {
		stopped <- server.Shutdown(context.Background())
	})
	if err := startup.Err(); err != nil {
		return errors.Join(err, listener.Close())
	}
	if draining() {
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
