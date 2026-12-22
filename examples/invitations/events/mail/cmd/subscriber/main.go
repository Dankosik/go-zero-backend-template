package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"example.com/backend/examples/invitations/events/mail/subscriber"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/telemetry"

	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"
)

func main() {
	ctx, stop := local.WorkerContext(4 * time.Second)
	defer stop()
	wrapped := proc.AddWrapUpListener(func() {
		logx.Info("mail_subscriber_stopping")
	})
	select {
	case <-proc.Done():
		return
	default:
	}
	file := flag.String("f", "examples/invitations/events/mail/cmd/subscriber/subscriber.yaml", "subscriber configuration")
	flag.Parse()
	var cfg subscriber.Config
	if err := local.LoadWithOptional(*file, &cfg); err != nil {
		fmt.Fprintln(os.Stderr, "mail subscriber failed", subscriber.ErrConfig)
		os.Exit(1)
	}
	err := subscriber.RunWithConfig(ctx, cfg)
	if ctx.Err() != nil {
		wrapped()
	}
	if err != nil {
		reason := "mail_subscriber_failed"
		switch {
		case errors.Is(err, subscriber.ErrConfig), errors.Is(err, postgres.ErrConfig),
			errors.Is(err, jetstream.ErrConfig), errors.Is(err, telemetry.ErrConfig):
			reason = subscriber.ErrConfig.Error()
		case errors.Is(err, subscriber.ErrAccess):
			reason = subscriber.ErrAccess.Error()
		case errors.Is(err, jetstream.ErrUnavailable), errors.Is(err, jetstream.ErrConsumer):
			reason = err.Error()
		}
		fmt.Fprintln(os.Stderr, "mail subscriber failed", reason)
		os.Exit(1)
	}
	logx.Info("mail_subscriber_drained")
}
