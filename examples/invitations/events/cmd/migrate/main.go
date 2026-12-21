package main

import (
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Main("invitations", []string{"app", "worker"}, jobsmigrate.River{})
}
