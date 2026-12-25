package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"example.com/backend/examples/standalone/internal/config"
	"example.com/backend/examples/standalone/internal/handler"
	"example.com/backend/examples/standalone/internal/svc"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

func main() {
	slog.SetDefault(local.NewLogger(os.Stdout))
	flags := flag.NewFlagSet("standalone", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "examples/standalone/etc/standalone.yaml", "service configuration")
	if err := flags.Parse(os.Args[1:]); err != nil || flags.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "standalone failed to start or close, check configuration and local ports")
		os.Exit(1)
	}
	if err := run(*file); err != nil {
		if errors.Is(err, web.ErrListen) {
			fmt.Fprintln(os.Stderr, "standalone listen_failed")
		} else {
			fmt.Fprintln(os.Stderr, "standalone failed to start or close, check configuration and local ports")
		}
		os.Exit(1)
	}
}

func run(file string) error {
	runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var c config.Config
	if err := local.Load(file, &c); err != nil {
		return err
	}

	ctx := svc.NewServiceContext(c)

	s, err := web.New("standalone", c.Config, nil)
	if err != nil {
		return err
	}
	defer s.Routes.Stop()
	handler.RegisterHandlers(s.Routes, ctx)
	return s.Serve(runCtx)
}
