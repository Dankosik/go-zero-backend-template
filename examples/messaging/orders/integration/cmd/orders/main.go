//go:build integration

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"

	"example.com/backend/examples/messaging/orders/integration/buyer"
	"example.com/backend/examples/messaging/orders/internal/handler"
	"example.com/backend/examples/messaging/orders/internal/svc"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"

	"github.com/zeromicro/go-zero/core/logx"
)

type config struct {
	local.Config
	Peers    struct{ Catalog local.Peer }
	Postgres postgres.Config
}

func (c config) Validate() error {
	return c.Peers.Catalog.Validate(c.Config)
}

func main() {
	file := flag.String("f", "examples/messaging/orders/etc/orders.yaml", "service configuration")
	flag.Parse()
	if err := run(*file); err != nil {
		if errors.Is(err, web.ErrListen) {
			fmt.Fprintln(os.Stderr, "orders listen_failed")
		} else {
			fmt.Fprintln(os.Stderr, "orders startup or shutdown failed")
		}
		os.Exit(1)
	}
}

func run(file string) (err error) {
	var c config
	if err := local.Load(file, &c); err != nil {
		return err
	}
	service, err := svc.New(c.Config, c.Peers.Catalog, c.Postgres)
	if err != nil {
		return err
	}
	s, err := web.New("orders", c.Config, service.Ready)
	if err != nil {
		return errors.Join(err, service.Close())
	}
	defer s.Routes.Stop()
	defer func() {
		err = errors.Join(err, service.Close())
		logx.Infow("orders shutdown", logx.Field("phase", "logger_closing"))
	}()
	handler.Register(s.Routes, service.Drafts, c.MaxBytes, buyer.Access(os.Getenv("ORDERS_ACCESS_FILE")))
	if err := s.Serve(context.Background()); err != nil {
		return err
	}
	logx.Infow("orders shutdown", logx.Field("phase", "users_done"))
	return nil
}
