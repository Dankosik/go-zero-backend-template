package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"example.com/backend/examples/payments/internal/app"
)

func main() {
	cfg, err := app.LoadConfig(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	startup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	err = app.Run(startup, cfg)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
