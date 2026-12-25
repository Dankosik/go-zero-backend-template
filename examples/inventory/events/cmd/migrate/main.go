package main

import (
	"io/fs"

	"example.com/backend/examples/inventory"
	"example.com/backend/examples/inventory/events"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:           "inventory",
		Roles:           []string{"app", "worker"},
		Migrations:      inventory.MigrationsFS,
		ExtraMigrations: []fs.FS{events.MigrationsFS},
		VerifySQL:       inventory.VerifySQL,
		ExtraVerifySQL:  []string{events.VerifySQL},
	}.Main()
}
