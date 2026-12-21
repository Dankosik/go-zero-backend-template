package main

import (
	"example.com/backend/examples/invitations/jobs/worker"
	"example.com/backend/internal/platform/jobs"
)

func main() {
	jobs.Main("invitations", "examples/invitations/jobs/cmd/worker/worker.yaml", worker.Run)
}
