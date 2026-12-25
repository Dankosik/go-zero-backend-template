package main

import (
	"example.com/backend/examples/notes"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:      "notes",
		Roles:      []string{"app"},
		Migrations: notes.MigrationsFS,
		VerifySQL:  notes.VerifySQL,
	}.Main()
}
