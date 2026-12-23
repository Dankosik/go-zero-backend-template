package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"

	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc"

	"example.com/backend/examples/rpc/catalog"
	"example.com/backend/examples/rpc/gen/catalogv1"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/runtime"
)

func main() {
	file := flag.String("f", "examples/rpc/catalog/etc/catalog.yaml", "service configuration")
	flag.Parse()
	if err := run(*file); err != nil {
		if errors.Is(err, peer.ErrListen) {
			fmt.Fprintln(os.Stderr, "catalog listen_failed")
		} else {
			fmt.Fprintln(os.Stderr, "catalog startup or shutdown failed")
		}
		os.Exit(1)
	}
}

func run(file string) (err error) {
	var c local.Config
	if err := local.Load(file, &c); err != nil {
		return err
	}
	server, err := peer.NewServer("catalog", c, func(g *grpc.Server) {
		catalogv1.RegisterCatalogServiceServer(g, catalog.Service{AmountMinor: 12345})
	})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, logx.Close()) }()
	defer server.Stop()
	return server.Serve(context.Background())
}
