package main

import (
	"example.com/backend/examples/invitations/events/mail/worker"
	"example.com/backend/internal/platform/jobs"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
)

func main() {
	jobs.MainWith("mail", "examples/invitations/events/mail/cmd/worker/worker.yaml", mailworker.DefaultShutdown,
		func(c *worker.Config) postgres.Config { return c.Postgres },
		worker.RunWithConfig,
	)
}
