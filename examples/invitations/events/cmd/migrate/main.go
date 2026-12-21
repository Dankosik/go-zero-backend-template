package main

import (
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{Owner: "invitations", Roles: []string{"app", "worker"}, River: jobsmigrate.River{}, Extension: "events"}.Main()
}
