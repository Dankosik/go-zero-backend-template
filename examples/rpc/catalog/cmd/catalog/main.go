package main

import (
	"flag"
	"fmt"
	"os"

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
		fmt.Fprintln(os.Stderr, "catalog startup or shutdown failed")
		os.Exit(1)
	}
}

func run(file string) error {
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
	defer server.Stop()
	server.Start()
	return nil
}
