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

	"example.com/backend/examples/messaging/orders/internal/repaircmd"
	"example.com/backend/internal/platform/runtime/correlation"
)

var errInvalidConfigFlag = errors.New("invalid configuration flag")

func parseConfigFlag(args []string) (string, error) {
	flags := flag.NewFlagSet("orders-repair", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var file string
	flags.Func("f", "operator configuration", func(value string) error {
		if file != "" || strings.TrimSpace(value) == "" {
			return errInvalidConfigFlag
		}
		file = value
		return nil
	})
	if flags.Parse(args) != nil || flags.NArg() != 0 || file == "" {
		return "", errInvalidConfigFlag
	}
	return file, nil
}

func main() {
	slog.SetDefault(correlation.NewLogger(os.Stderr))
	file, err := parseConfigFlag(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "publication repair unconfirmed, check authorization and decision history")
		os.Exit(1)
	}
	parent, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	evidence, err := repaircmd.Run(ctx, file)
	cancel()
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "publication repair unconfirmed, check authorization and decision history")
		os.Exit(1)
	}
	fmt.Printf("publication review recorded first=%d last=%d accepted_sequence=%d\n", //nolint:forbidigo // CLI command result on stdout
		evidence.First, evidence.Last, evidence.Accepted)
}
