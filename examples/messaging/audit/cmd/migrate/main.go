package main

import (
	"example.com/backend/examples/messaging/audit"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:      "audit",
		Roles:      []string{"worker"},
		Migrations: audit.MigrationsFS,
		VerifySQL:  audit.VerifySQL,
	}.Main()
}
