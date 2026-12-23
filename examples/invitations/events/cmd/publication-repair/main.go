package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/zeromicro/go-zero/core/logx"

	eventsrepair "example.com/backend/examples/invitations/events/repair"
	"example.com/backend/internal/platform/jetstream"
	outboxrepair "example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/recovery"
)

func errorReason(err error) string {
	switch {
	case errors.Is(err, recovery.ErrConfig), errors.Is(err, postgres.ErrConfig), errors.Is(err, jetstream.ErrConfig):
		return recovery.ErrConfig.Error()
	case errors.Is(err, eventsrepair.ErrAccess):
		return eventsrepair.ErrAccess.Error()
	case errors.Is(err, outboxrepair.ErrIneligible):
		return outboxrepair.ErrIneligible.Error()
	case errors.Is(err, outboxrepair.ErrHistory):
		return outboxrepair.ErrHistory.Error()
	default:
		return "publication_repair_unavailable"
	}
}

func main() {
	logx.SetWriter(logx.NewWriter(os.Stderr))
	file := flag.String("f", "examples/invitations/events/cmd/publication-repair/repair.yaml", "operator configuration")
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, recovery.ErrConfig)
		os.Exit(1)
	}
	parent, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	report, err := eventsrepair.Run(ctx, *file)
	cancel()
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, errorReason(err))
		os.Exit(1)
	}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		fmt.Fprintln(os.Stderr, "publication_repair_unavailable")
		os.Exit(1)
	}
}
