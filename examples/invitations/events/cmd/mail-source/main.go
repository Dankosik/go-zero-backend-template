package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/zeromicro/go-zero/core/logx"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/rpc/mailserver"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

var (
	errConfig   = errors.New("configuration_invalid")
	errPostgres = errors.New("postgres_startup_failed")
	errStartup  = errors.New("rpc_startup_failed")
)

func main() {
	file := flag.String("f", "examples/invitations/events/cmd/mail-source/source.yaml", "mail source configuration")
	flag.Parse()
	if err := run(*file); err != nil {
		fmt.Fprintln(os.Stderr, "invitations mail source failed", failureCause(err))
		os.Exit(1)
	}
}

func failureCause(err error) string {
	switch {
	case errors.Is(err, errConfig):
		return errConfig.Error()
	case errors.Is(err, errPostgres):
		return errPostgres.Error()
	case errors.Is(err, errStartup):
		return errStartup.Error()
	case errors.Is(err, peer.ErrListen):
		return peer.ErrListen.Error()
	case errors.Is(err, peer.ErrServe):
		return peer.ErrServe.Error()
	case errors.Is(err, context.Canceled):
		return "startup_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout"
	default:
		return "unexpected_error"
	}
}

func run(file string) (err error) {
	var c mailserver.Config
	if err := local.Load(file, &c); err != nil {
		return errConfig
	}
	defer func() { err = errors.Join(err, logx.Close()) }()
	ctx, cancel := local.Startup(5 * time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, "invitations", c.Postgres)
	if err != nil {
		return errPostgres
	}
	defer pool.Close()
	server, err := mailserver.NewServer(ctx, c.RPC, svc.Invitations{DB: pool})
	if err != nil {
		return errStartup
	}
	defer server.Stop()
	return server.Serve(ctx)
}
