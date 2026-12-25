package main

import (
	"fmt"
	"log/slog"
	"os"
	"time"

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
	startup, cancel := local.Startup(3 * time.Second)
	defer cancel()
	c, err := app.LoadConfig(os.Args[1:])
	if err != nil {
		return err
	}
	enqueue, err := producer.New()
	if err != nil {
		return err
	}
	return app.Run(startup, c, &booking.Delivery{Enqueue: enqueue, AccessSQL: producer.AccessSQL})
}
