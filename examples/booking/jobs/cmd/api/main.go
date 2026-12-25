package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"example.com/backend/examples/booking"
	"example.com/backend/examples/booking/internal/app"
	"example.com/backend/examples/booking/jobs/producer"
	"example.com/backend/internal/platform/runtime"
)

func main() {
	slog.SetDefault(local.NewLogger(os.Stdout))
	if err := start(); err != nil {
		phase, cause := app.Failure(err)
		fmt.Fprintf(os.Stderr, "booking phase=%s outcome=failed cause=%s\n", phase, cause)
		os.Exit(1)
	}
}

func start() error {
	runCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	c, err := app.LoadConfig(os.Args[1:])
	if err != nil {
		return err
	}
	enqueue, err := producer.New()
	if err != nil {
		return err
	}
	return app.Run(runCtx, c, &booking.Delivery{Enqueue: enqueue, AccessSQL: producer.AccessSQL})
}
