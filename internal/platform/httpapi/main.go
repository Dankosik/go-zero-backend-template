package httpapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

func Main(name, defaultFile string, mount func(*http.ServeMux, local.Config)) {
	slog.SetDefault(local.NewLogger(os.Stdout))
	if err := run(name, defaultFile, mount); err != nil {
		if errors.Is(err, web.ErrListen) {
			fmt.Fprintln(os.Stderr, name, "listen_failed")
		} else {
			fmt.Fprintln(os.Stderr, name, "failed to start or close, check configuration and local ports")
		}
		os.Exit(1)
	}
}

func run(name, defaultFile string, mount func(*http.ServeMux, local.Config)) error {
	file, err := local.ParseConfigFlag(name, defaultFile, os.Args[1:])
	if err != nil {
		return err
	}
	if mount == nil {
		return errors.New("missing route registration")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var cfg local.Config
	if err := local.Load(file, &cfg); err != nil {
		return err
	}
	mux := http.NewServeMux()
	mount(mux, cfg)
	server, err := web.New(cfg.Server(), mux)
	if err != nil {
		return err
	}
	return server.Serve(ctx)
}
