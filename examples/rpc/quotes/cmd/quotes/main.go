package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/zeromicro/go-zero/core/logx"

	"example.com/backend/examples/rpc/quotes/internal/config"
	"example.com/backend/examples/rpc/quotes/internal/handler"
	"example.com/backend/examples/rpc/quotes/internal/svc"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

func main() {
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
	var c config.Config
	if err := local.Load(file, &c); err != nil {
		return err
	}

	ctx, err := svc.NewServiceContext(c)
	if err != nil {
		return err
	}
	s, err := web.New("quotes", c.Config, ctx.Ready)
	if err != nil {
		return errors.Join(err, ctx.Close())
	}
	defer s.Routes.Stop()
	defer func() {
		err = errors.Join(err, ctx.Close())
		logx.Infow("quotes shutdown", logx.Field("phase", "logger_closing"))
	}()
	handler.RegisterHandlers(s.Routes, ctx)
	if err := s.Serve(context.Background()); err != nil {
		return err
	}
	logx.Infow("quotes shutdown", logx.Field("phase", "users_done"))

	return nil
}
