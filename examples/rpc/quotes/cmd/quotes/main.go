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

	"example.com/backend/examples/rpc/quotes/internal/config"
	"example.com/backend/examples/rpc/quotes/internal/handler"
	"example.com/backend/examples/rpc/quotes/internal/svc"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

func main() {
	slog.SetDefault(local.NewLogger(os.Stdout))
	flags := flag.NewFlagSet("quotes", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "examples/rpc/quotes/etc/quotes.yaml", "service configuration")
	if err := flags.Parse(os.Args[1:]); err != nil || flags.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "quotes failed to start or close, check configuration and local ports")
		os.Exit(1)
	}
	if err := run(*file); err != nil {
		if errors.Is(err, web.ErrListen) {
			fmt.Fprintln(os.Stderr, "quotes listen_failed")
		} else {
			fmt.Fprintln(os.Stderr, "quotes failed to start or close, check configuration and local ports")
		}
		os.Exit(1)
	}
}

func run(file string) (err error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var c config.Config
	if err := local.Load(file, &c); err != nil {
		return err
	}

	svcCtx, err := svc.NewServiceContext(c)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	handler.Mount(mux, svcCtx)
	s, err := web.New(c.Server(), mux, web.WithReady(svcCtx.Ready))
	if err != nil {
		return errors.Join(err, svcCtx.Close())
	}
	defer func() {
		if errors.Is(err, web.ErrDrainTimeout) {
			return
		}
		err = errors.Join(err, svcCtx.Close())
		slog.Info("quotes shutdown", slog.String("phase", "logger_closing"))
	}()
	if err := s.Serve(ctx); err != nil {
		return err
	}
	slog.Info("quotes shutdown", slog.String("phase", "users_done"))

	return nil
}
