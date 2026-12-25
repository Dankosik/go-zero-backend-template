package main

import (
	"example.com/backend/examples/invitations/events/mail/worker"
	"example.com/backend/internal/platform/jobs"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry"
)

func main() {
	jobs.Command[worker.Config]{
		Owner:        "mail",
		ConfigFile:   "examples/invitations/events/mail/cmd/worker/worker.yaml",
		ShutdownWait: mailworker.DefaultShutdown,
		Postgres:     func(c *worker.Config) postgres.Config { return c.Postgres },
		Telemetry:    func(c *worker.Config) *telemetry.Config { return c.Telemetry },
		Run:          worker.RunWithConfig,
	}.Main()
}
