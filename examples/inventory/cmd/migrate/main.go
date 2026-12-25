package main

import (
	"example.com/backend/examples/inventory"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:      "inventory",
		Roles:      []string{"app"},
		Migrations: inventory.MigrationsFS,
		VerifySQL:  inventory.VerifySQL,
	}.Main()
}
