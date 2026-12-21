package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"

	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/web"
	"example.com/backend/services/standalone/internal/config"
	"example.com/backend/services/standalone/internal/handler"
	"example.com/backend/services/standalone/internal/svc"
)

func main() {
	file := flag.String("f", "services/standalone/etc/standalone.yaml", "service configuration")
	flag.Parse()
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
	return s.Serve(context.Background())
}
