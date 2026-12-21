package app

import (
	"context"
	"errors"
	"fmt"
	"os"

	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/adoption/invitations/internal/handler"
	"example.com/backend/tests/adoption/invitations/internal/svc"

	"github.com/zeromicro/go-zero/core/proc"
	"github.com/zeromicro/go-zero/rest"
)

type Config struct {
	local.Server
	TLS      web.TLS
	Postgres postgres.Config
}

var ErrConfig = errors.New("configuration_invalid")

func (c Config) Validate() error {
	if err := web.ValidateHTTPS(c.Server); err != nil {
		return err
	}
	if c.TimeoutMillis <= svc.WriteReserve.Milliseconds() {
		return errors.New("TimeoutMillis must leave time for a write")
	}
	return nil
}

type Access struct {
	Auth      rest.Middleware
	Authorize func(context.Context, svc.Action) (svc.Actor, error)
}

func Run(startup context.Context, c Config, verifier web.Verifier, access Access) error {
	if err := c.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrConfig, err)
	}
	if access.Auth == nil || access.Authorize == nil {
		return web.ErrTrust
	}
	proc.AddWrapUpListener(func() { fmt.Fprintln(os.Stderr, "invitations phase=stopping") })
	pool, err := postgres.NewPool(startup, "invitations", c.Postgres)
	if err != nil {
		return err
	}
	var server *web.Server
	defer func() {
		pool.Close()
		fmt.Fprintln(os.Stderr, "invitations phase=postgres_closed")
		if server != nil {
			fmt.Fprintln(os.Stderr, "invitations phase=logger_closing")
			server.Routes.Stop()
		}
	}()
	invitations := svc.Invitations{DB: pool}
	if err := invitations.CheckStartup(startup); err != nil {
		return err
	}
	server, err = web.NewProtected(startup, "invitations", c.Server, c.TLS, verifier, invitations.Ready)
	if err != nil {
		return err
	}
	handler.RegisterHandlers(server.Routes, &svc.ServiceContext{
		MaxBytes:  c.MaxBytes,
		Auth:      access.Auth,
		Authorize: access.Authorize,
		Create:    invitations.Create,
		Get:       invitations.Get,
	})
	if err := server.Serve(startup); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "invitations phase=users_done acquired=%d\n", pool.Stat().AcquiredConns())
	return nil
}
