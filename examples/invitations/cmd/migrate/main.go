package main

import (
	"example.com/backend/examples/invitations"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:      "invitations",
		Roles:      []string{"app"},
		Migrations: invitations.MigrationsFS,
		VerifySQL:  invitations.VerifySQL,
	}.Main()
}
