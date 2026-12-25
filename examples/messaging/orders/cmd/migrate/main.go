package main

import (
	"example.com/backend/examples/messaging/orders"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:      "orders",
		Roles:      []string{"app", "worker"},
		Migrations: orders.MigrationsFS,
		VerifySQL:  orders.VerifySQL,
		River:      jobsmigrate.River{},
	}.Main()
}
