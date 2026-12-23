package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/zeromicro/go-zero/core/logx"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/rpc/mailserver"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

func main() {
	file := flag.String("f", "examples/invitations/events/cmd/mail-source/source.yaml", "mail source configuration")
	flag.Parse()
	if err := run(*file); err != nil {
		fmt.Fprintln(os.Stderr, "invitations mail source failed", err)
		os.Exit(1)
	}
}

func run(file string) (err error) {
	var c mailserver.Config
	if err := local.Load(file, &c); err != nil {
		return errors.New("configuration")
	}
	defer func() { err = errors.Join(err, logx.Close()) }()
	ctx, cancel := local.Startup(5 * time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, "invitations", c.Postgres)
	if err != nil {
		return errors.New("postgres configuration")
	}
	defer pool.Close()
	server, err := mailserver.NewServer(ctx, c.RPC, svc.Invitations{DB: pool})
	if err != nil {
		return errors.New("RPC or database startup")
	}
	defer server.Stop()
	return server.Serve(ctx)
}
