//go:build integration

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/rpc/catalog"
	"example.com/backend/examples/rpc/gen/catalogv1"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/runtime"
)

type counted struct {
	catalog.Service
	calls *os.File
	hold  string
}

func (c counted) GetOffer(ctx context.Context, req *catalogv1.GetOfferRequest) (*catalogv1.GetOfferResponse, error) {
	if c.calls != nil {
		if _, err := c.calls.WriteString("lookup\n"); err != nil {
			return nil, status.Error(codes.Unavailable, "counter unavailable")
		}
	}
	if c.hold != "" {
		if _, err := os.Stat(c.hold); err == nil {
			ticker := time.NewTicker(5 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-ticker.C:
				}
				if _, err := os.Stat(c.hold); errors.Is(err, fs.ErrNotExist) {
					break
				} else if err != nil {
					return nil, status.Error(codes.Unavailable, "hold unavailable")
				}
			}
		} else if !errors.Is(err, fs.ErrNotExist) {
			return nil, status.Error(codes.Unavailable, "hold unavailable")
		}
	}
	return c.Service.GetOffer(ctx, req)
}

func main() {
	slog.SetDefault(local.NewLogger(os.Stdout))
	flags := flag.NewFlagSet("catalog", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "", "service configuration")
	if err := flags.Parse(os.Args[1:]); err != nil || flags.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "catalog startup or shutdown failed")
		os.Exit(1)
	}
	if err := run(*file); err != nil {
		fmt.Fprintln(os.Stderr, "catalog startup or shutdown failed")
		os.Exit(1)
	}
}

func run(file string) error {
	runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c := local.Config{Profile: "local", ListenOn: "127.0.0.1:8090", TimeoutMillis: 500, MaxConcurrent: 32, MaxBytes: 4096}
	if file != "" {
		if err := local.Load(file, &c); err != nil {
			return err
		}
	}
	if addr := os.Getenv("CATALOG_ADDR"); addr != "" {
		c.ListenOn = addr
	}
	server := counted{AmountMinor: 100, hold: os.Getenv("CATALOG_HOLD")}
	if path := os.Getenv("CATALOG_CALLS"); path != "" {
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		server.calls = f
	}
	s, err := peer.NewServer("catalog", c, func(g *grpc.Server) {
		catalogv1.RegisterCatalogServiceServer(g, &server)
	})
	if err != nil {
		return err
	}
	defer s.Stop()
	return s.Serve(runCtx)
}
