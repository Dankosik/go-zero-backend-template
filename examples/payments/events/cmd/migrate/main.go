package main

import (
	"example.com/backend/examples/payments"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:      "payments",
		Roles:      []string{"app", "worker"},
		Migrations: payments.MigrationsFS,
		VerifySQL:  payments.VerifySQL,
		River:      jobsmigrate.River{},
	}.Main()
}
