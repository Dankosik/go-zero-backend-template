package main

import (
	"example.com/backend/examples/payments"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner: "payments",
		Roles: []string{"app", "worker"},
		Base:  migrate.Input{FS: payments.MigrationsFS, VerifySQL: payments.VerifySQL},
		River: jobsmigrate.Apply,
	}.Main()
}
