package main

import (
	"example.com/backend/examples/messaging/projection"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:      "projection",
		Roles:      []string{"worker"},
		Migrations: projection.MigrationsFS,
		VerifySQL:  projection.VerifySQL,
		River:      jobsmigrate.River{},
	}.Main()
}
