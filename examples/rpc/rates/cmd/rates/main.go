package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	"example.com/backend/examples/rpc/gen/ratesv1"
	"example.com/backend/examples/rpc/rates/internal/config"
	"example.com/backend/examples/rpc/rates/internal/server"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/runtime"
)

func main() {
	slog.SetDefault(local.NewLogger(os.Stdout))
	file, err := local.ParseConfigFlag("rates", "examples/rpc/rates/etc/rates.yaml", os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "rates failed to start or close, check configuration and local ports")
		os.Exit(1)
	}
	if err := run(file); err != nil {
		if errors.Is(err, peer.ErrListen) {
			fmt.Fprintln(os.Stderr, "rates listen_failed")
		} else {
			fmt.Fprintln(os.Stderr, "rates failed to start or close, check configuration and local ports")
		}
		os.Exit(1)
	}
}

func run(file string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var c config.Config
	if err := local.Load(file, &c); err != nil {
		return err
	}

	s, err := peer.NewServer(c.Config, func(g *grpc.Server) {
		ratesv1.RegisterRatesServiceServer(g, server.NewRatesServiceServer())
	})
	if err != nil {
		return err
	}
	defer s.Stop()
	return s.Serve(ctx)
}
