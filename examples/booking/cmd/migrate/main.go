package main

import (
	"example.com/backend/examples/booking/schema"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:      "booking",
		Roles:      []string{"app"},
		Migrations: schema.MigrationsFS,
		VerifySQL:  schema.VerifySQL,
	}.Main()
}
