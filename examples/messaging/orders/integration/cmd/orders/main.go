//go:build integration

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"example.com/backend/examples/messaging/orders/integration/buyer"
	"example.com/backend/examples/messaging/orders/internal/handler"
	"example.com/backend/examples/messaging/orders/internal/svc"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

type config struct {
	local.Config `yaml:",inline"`
	Peers        struct {
		Catalog local.Peer `yaml:"Catalog"`
	} `yaml:"Peers"`
	Postgres postgres.Config `yaml:"Postgres"`
}

func (c config) Validate() error {
	return c.Peers.Catalog.Validate(c.Config)
}

func main() {
	slog.SetDefault(local.NewLogger(os.Stdout))
	flags := flag.NewFlagSet("orders", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "examples/messaging/orders/etc/orders.yaml", "service configuration")
	if err := flags.Parse(os.Args[1:]); err != nil || flags.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "orders startup or shutdown failed")
		os.Exit(1)
	}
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
	runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var c config
	if err := local.Load(file, &c); err != nil {
		return err
	}
	service, err := svc.New(runCtx, c.Config, c.Peers.Catalog, c.Postgres)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	handler.Register(mux, service.Drafts, c.MaxBytes, buyer.Access(os.Getenv("ORDERS_ACCESS_FILE")))
	s, err := web.New(c.Server(), mux, web.WithReady(service.Ready))
	if err != nil {
		return errors.Join(err, service.Close())
	}
	defer func() {
		if errors.Is(err, web.ErrDrainTimeout) {
			return
		}
		err = errors.Join(err, service.Close())
		slog.Info("orders shutdown", slog.String("phase", "logger_closing"))
	}()
	noticeDone := make(chan struct{})
	stopNotice := context.AfterFunc(runCtx, func() {
		defer close(noticeDone)
		slog.Info("orders shutdown", slog.String("phase", "stopping"))
	})
	serveErr := s.Serve(runCtx)
	if !stopNotice() {
		<-noticeDone
	}
	if serveErr != nil {
		return serveErr
	}
	slog.Info("orders shutdown", slog.String("phase", "users_done"))
	return nil
}
