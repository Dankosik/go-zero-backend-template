package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/adoption/invitations/internal/app"
	"example.com/backend/tests/adoption/invitations/internal/svc"
)

func main() {
	if err := start(); err != nil {
		phase, cause := failure(err)
		fmt.Fprintf(os.Stderr, "invitations phase=%s outcome=failed cause=%s\n", phase, cause)
		os.Exit(1)
	}
}

func failure(err error) (phase, cause string) {
	switch {
	case errors.Is(err, web.ErrServe):
		return "serve", "serve_failed"
	case errors.Is(err, context.Canceled):
		return "startup", "startup_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup", "startup_timeout"
	case errors.Is(err, svc.ErrDependencyTimeout):
		return "startup", "postgres_timeout"
	case errors.Is(err, svc.ErrDependencyUnavailable):
		return "startup", "postgres_unavailable"
	}
	for _, known := range []error{app.ErrConfig, postgres.ErrConfig, postgres.ErrTarget, web.ErrTrust, web.ErrListen} {
		if errors.Is(err, known) {
			return "startup", known.Error()
		}
	}
	return "lifecycle", "unexpected_error"
}

func start() error {
	startup, cancel := local.Startup(3 * time.Second)
	defer cancel()
	flags := flag.NewFlagSet("invitations", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	file := flags.String("f", "", "service configuration")
	var c app.Config
	if flags.Parse(os.Args[1:]) != nil || flags.NArg() != 0 || local.Load(*file, &c) != nil {
		return app.ErrConfig
	}
	return app.Run(startup, c, nil)
}
