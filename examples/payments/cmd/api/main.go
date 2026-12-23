package main

import (
	"fmt"
	"os"
	"time"

	"example.com/backend/examples/payments/internal/app"
	"example.com/backend/internal/platform/runtime"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	cfg, err := app.LoadConfig(args)
	if err != nil {
		fmt.Fprintln(os.Stderr, app.Failure(err))
		return 1
	}
	startup, cancel := local.Startup(10 * time.Second)
	defer cancel()
	if err := app.Run(startup, cfg); err != nil {
		fmt.Fprintln(os.Stderr, app.Failure(err))
		return 1
	}
	return 0
}
