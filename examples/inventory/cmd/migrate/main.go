package main

import (
	"example.com/backend/examples/inventory"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner: "inventory",
		Roles: []string{"app"},
		Base:  migrate.Input{FS: inventory.MigrationsFS, VerifySQL: inventory.VerifySQL},
	}.Main()
}
