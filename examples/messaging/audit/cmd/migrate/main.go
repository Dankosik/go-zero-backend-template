package main

import (
	"example.com/backend/examples/messaging/audit"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner: "audit",
		Roles: []string{"worker"},
		Base:  migrate.Input{FS: audit.MigrationsFS, VerifySQL: audit.VerifySQL},
	}.Main()
}
