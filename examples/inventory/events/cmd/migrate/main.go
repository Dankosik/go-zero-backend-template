package main

import (
	"example.com/backend/examples/inventory"
	"example.com/backend/examples/inventory/events"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:           "inventory",
		Roles:           []string{"app", "worker"},
		Base:            inventory.Migrations(),
		Extra:           []migrate.Input{{FS: events.MigrationsFS, VerifySQL: events.VerifySQL}},
		SchemaVerifySQL: []string{migrate.VerifyInboxSQL},
	}.Main()
}
