package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/tests/adoption/testdata/messaging/internal/gen/catalogv1"

	"github.com/zeromicro/go-zero/core/conf"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type catalog struct {
	catalogv1.UnimplementedCatalogServiceServer
	calls *os.File
}

func (c catalog) GetOffer(_ context.Context, req *catalogv1.GetOfferRequest) (*catalogv1.GetOfferResponse, error) {
	if c.calls != nil {
		if _, err := c.calls.WriteString("lookup\n"); err != nil {
			return nil, status.Error(codes.Unavailable, "counter unavailable")
		}
	}
	if req.ProductId != "00000000-0000-4000-8000-000000000001" {
		return nil, status.Error(codes.NotFound, "unknown product")
	}
	return &catalogv1.GetOfferResponse{ProductId: req.ProductId, AmountMinor: new(int64(100)), Currency: "USD", OfferRevision: new(int64(7))}, nil
}

func main() {
	file := flag.String("f", "", "service configuration")
	flag.Parse()
	if err := run(*file); err != nil {
		fmt.Fprintln(os.Stderr, "catalog startup or shutdown failed")
		os.Exit(1)
	}
}

func run(file string) error {
	c := local.Config{Profile: "local", ListenOn: "127.0.0.1:8090", TimeoutMillis: 500, MaxConcurrent: 32, MaxBytes: 4096}
	if file != "" {
		if err := conf.Load(file, &c); err != nil {
			return err
		}
	}
	if addr := os.Getenv("CATALOG_ADDR"); addr != "" {
		c.ListenOn = addr
	}
	server := catalog{}
	if path := os.Getenv("CATALOG_CALLS"); path != "" {
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0600)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		server.calls = f
	}
	s, err := peer.NewServer("catalog", c, func(g *grpc.Server) {
		catalogv1.RegisterCatalogServiceServer(g, server)
	})
	if err != nil {
		return err
	}
	defer s.Stop()
	s.Start()
	return nil
}
