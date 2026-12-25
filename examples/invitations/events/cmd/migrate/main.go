package main

import (
	"io/fs"

	"example.com/backend/examples/invitations"
	"example.com/backend/examples/invitations/events"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:           "invitations",
		Roles:           []string{"app", "worker"},
		Migrations:      invitations.MigrationsFS,
		ExtraMigrations: []fs.FS{events.MigrationsFS},
		VerifySQL:       invitations.VerifySQL,
		ExtraVerifySQL:  []string{events.VerifySQL},
		River:           jobsmigrate.River{},
	}.Main()
}
