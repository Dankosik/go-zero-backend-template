package main

import (
	"example.com/backend/examples/invitations/events/mail"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:      "mail",
		Roles:      []string{"worker"},
		Migrations: mail.MigrationsFS,
		VerifySQL:  mail.VerifySQL,
		River:      jobsmigrate.Apply,
	}.Main()
}
