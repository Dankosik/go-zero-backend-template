package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/adoption/testdata/messaging/services/audit/internal/consumer"

	"github.com/zeromicro/go-zero/core/conf"
)

type config struct {
	Postgres postgres.Config
	Approval redrive.Approval
}

func main() {
	file := flag.String("f", "", "operator-approved recovery configuration")
	flag.Parse()
	var c config
	if flag.NArg() != 0 || *file == "" || conf.Load(*file, &c) != nil || c.Approval.Validate() != nil {
		fmt.Fprintln(os.Stderr, redrive.ErrDenied)
		os.Exit(1)
	}
	if err := run(c); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(c config) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "audit", c.Postgres)
	if err != nil {
		return redrive.ErrUnavailable
	}
	defer pool.Close()
	report, err := redrive.Run(ctx, pool, c.Approval, redrive.Handler{Apply: consumer.Apply, Match: consumer.Match})
	if err != nil {
		return err
	}
	if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
		return redrive.ErrUnavailable
	}
	return nil
}
