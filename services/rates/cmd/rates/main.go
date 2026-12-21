package main

import (
	"flag"
	"fmt"
	"os"

	"example.com/backend/internal/gen/ratesv1"
	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/services/rates/internal/config"
	"example.com/backend/services/rates/internal/server"
	"example.com/backend/services/rates/internal/svc"

	"google.golang.org/grpc"
)

func main() {
	file := flag.String("f", "services/rates/etc/rates.yaml", "service configuration")
	flag.Parse()
	if err := run(*file); err != nil {
		fmt.Fprintln(os.Stderr, "rates failed to start or close, check configuration and local ports")
		os.Exit(1)
	}
}

func run(file string) error {
	var c config.Config
	if err := local.Load(file, &c); err != nil {
		return err
	}

	ctx := svc.NewServiceContext(c)

	s, err := peer.NewServer("rates", c.Config, func(g *grpc.Server) {
		ratesv1.RegisterRatesServiceServer(g, server.NewRatesServiceServer(ctx))
	})
	if err != nil {
		return err
	}
	defer s.Stop()
	s.Start()

	return nil
}
