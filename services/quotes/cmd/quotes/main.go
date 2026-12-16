package main

import (
	"flag"
	"fmt"
	"os"

	"example.com/backend/services/quotes/internal/config"
	"example.com/backend/services/quotes/internal/svc"

	"example.com/backend/internal/platform/web"
	"example.com/backend/services/quotes/internal/handler"

	"github.com/zeromicro/go-zero/core/conf"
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
	if err := conf.Load(file, &c); err != nil {
		return err
	}

	ctx, err := svc.NewServiceContext(c)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := ctx.Close(); err == nil {
			err = closeErr
		}
	}()

	s, err := web.New("quotes", c.Config, ctx.Ready)
	if err != nil {
		return err
	}
	defer s.Stop()
	handler.RegisterHandlers(s, ctx)
	s.StartWithOpts(web.Options(c.Config))

	return nil
}
