package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/rpc/mailserver"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

const defaultConfigFile = "examples/invitations/events/cmd/mail-source/source.yaml"

var (
	errConfig   = errors.New("configuration_invalid")
	errPostgres = errors.New("postgres_startup_failed")
	errStartup  = errors.New("rpc_startup_failed")
)

func parseConfigFlag(args []string) (string, error) {
	flags := flag.NewFlagSet("mail-source", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := defaultConfigFile
	var sawFile bool
	flags.Func("f", "mail source configuration", func(value string) error {
		if sawFile || strings.TrimSpace(value) == "" {
			return errConfig
		}
		sawFile = true
		file = value
		return nil
	})
	if flags.Parse(args) != nil || flags.NArg() != 0 || strings.TrimSpace(file) == "" {
		return "", errConfig
	}
	return file, nil
}

func main() {
	slog.SetDefault(local.NewLogger(os.Stdout))
	file, err := parseConfigFlag(os.Args[1:])
	if err == nil {
		err = run(file)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "invitations mail source failed", failureCause(err))
		os.Exit(1)
	}
}

func failureCause(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "startup_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout"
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
	default:
		return "unexpected_error"
	}
}

func run(file string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runWithContext(ctx, file)
}

func runWithContext(ctx context.Context, file string) error {
	var c mailserver.Config
	if err := local.Load(file, &c); err != nil {
		return errConfig
	}
	startup, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(startup, "invitations", c.Postgres)
	if err != nil {
		if ctxErr := startup.Err(); ctxErr != nil {
			return errors.Join(errPostgres, ctxErr)
		}
		return errPostgres
	}
	defer pool.Close()
	server, err := mailserver.NewServer(startup, c.RPC, svc.Invitations{DB: pool})
	if err != nil {
		if ctxErr := startup.Err(); ctxErr != nil {
			return errors.Join(errStartup, ctxErr)
		}
		return errStartup
	}
	if err := startup.Err(); err != nil {
		return errors.Join(errStartup, err)
	}
	cancel()
	defer server.Stop()
	return server.Serve(ctx)
}
