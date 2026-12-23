package main

import (
	"time"

	"example.com/backend/examples/payments/events/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
)

func main() {
	jobs.MainWith("payments", "examples/payments/events/cmd/relay/relay.yaml", 5*time.Second,
		func(c *worker.Config) postgres.Config { return c.Postgres },
		worker.RunWithConfig,
	)
}
