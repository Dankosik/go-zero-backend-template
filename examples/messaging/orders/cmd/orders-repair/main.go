package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/zeromicro/go-zero/core/logx"

	"example.com/backend/examples/messaging/orders/internal/repaircmd"
)

func main() {
	logx.SetWriter(logx.NewWriter(os.Stderr))
	file := flag.String("f", "", "operator configuration")
	flag.Parse()
	parent, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	evidence, err := repaircmd.Run(ctx, *file)
	cancel()
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "publication repair unconfirmed, check authorization and decision history")
		os.Exit(1)
	}
	fmt.Printf("publication review recorded first=%d last=%d accepted_sequence=%d\n", //nolint:forbidigo // CLI command result on stdout
		evidence.First, evidence.Last, evidence.Accepted)
}
