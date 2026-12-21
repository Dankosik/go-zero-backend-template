package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/tests/adoption/testdata/messaging/internal/gen/catalogv1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type catalog struct {
	catalogv1.UnimplementedCatalogServiceServer
}

func (catalog) GetOffer(_ context.Context, req *catalogv1.GetOfferRequest) (*catalogv1.GetOfferResponse, error) {
	if req.ProductId != "00000000-0000-4000-8000-000000000001" {
		return nil, status.Error(codes.NotFound, "unknown product")
	}
	return &catalogv1.GetOfferResponse{
		ProductId: req.ProductId, AmountMinor: new(int64(12345)), Currency: "USD", OfferRevision: new(int64(7)),
	}, nil
}

func main() {
	file := flag.String("f", "services/catalog/etc/catalog.yaml", "service configuration")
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
		catalogv1.RegisterCatalogServiceServer(g, catalog{})
	})
	if err != nil {
		return err
	}
	defer server.Stop()
	server.Start()
	return nil
}
