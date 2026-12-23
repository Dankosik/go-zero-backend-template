package main

import (
	"time"

	"example.com/backend/examples/invitations/events/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

func main() {
	jobs.MainWith("invitations", "examples/invitations/events/cmd/worker/worker.yaml", 5*time.Second,
		func(c *worker.Config) postgres.Config { return c.Postgres },
		func(c *worker.Config) *telemetry.Config { return c.Telemetry },
		worker.RunWithConfig,
	)
}
