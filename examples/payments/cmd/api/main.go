package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"example.com/backend/examples/payments/internal/app"
	"example.com/backend/internal/platform/runtime"
)

func main() {
	slog.SetDefault(local.NewLogger(os.Stdout))
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg, err := app.LoadConfig(args)
	if err != nil {
		fmt.Fprintln(os.Stderr, app.Failure(err))
		return 1
	}
	if err := app.Run(runCtx, cfg); err != nil {
		fmt.Fprintln(os.Stderr, app.Failure(err))
		return 1
	}
	return 0
}
