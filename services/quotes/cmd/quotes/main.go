package main

import (
	"errors"
	"flag"
	"fmt"
	"os"

	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/web"
	"example.com/backend/services/quotes/internal/config"
	"example.com/backend/services/quotes/internal/handler"
	"example.com/backend/services/quotes/internal/svc"

	"github.com/zeromicro/go-zero/core/logx"
)

func main() {
	file := flag.String("f", "services/quotes/etc/quotes.yaml", "service configuration")
	flag.Parse()
	if err := run(*file); err != nil {
		fmt.Fprintln(os.Stderr, "quotes failed to start or close, check configuration and local ports")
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
	defer s.Stop()
	defer func() {
		err = errors.Join(err, ctx.Close())
		logx.Infow("quotes shutdown", logx.Field("phase", "logger_closing"))
	}()
	handler.RegisterHandlers(s, ctx)
	s.StartWithOpts(web.Options(c.Config))
	logx.Infow("quotes shutdown", logx.Field("phase", "users_done"))

	return nil
}
