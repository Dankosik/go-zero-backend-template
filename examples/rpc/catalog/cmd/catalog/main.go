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

	"example.com/backend/examples/rpc/catalog"
	"example.com/backend/examples/rpc/gen/catalogv1"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/runtime"
)

func main() {
	slog.SetDefault(local.NewLogger(os.Stdout))
	file, err := local.ParseConfigFlag("catalog", "examples/rpc/catalog/etc/catalog.yaml", os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "catalog startup or shutdown failed")
		os.Exit(1)
	}
	if err := run(file); err != nil {
		if errors.Is(err, peer.ErrListen) {
			fmt.Fprintln(os.Stderr, "catalog listen_failed")
		} else {
			fmt.Fprintln(os.Stderr, "catalog startup or shutdown failed")
		}
		os.Exit(1)
	}
}

func run(file string) error {
	runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var c local.Config
	if err := local.Load(file, &c); err != nil {
		return err
	}
	server, err := peer.NewServer(c, func(g *grpc.Server) {
		catalogv1.RegisterCatalogServiceServer(g, catalog.Service{AmountMinor: 12345})
	})
	if err != nil {
		return err
	}
	defer server.Stop()
	return server.Serve(runCtx)
}
