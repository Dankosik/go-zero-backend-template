package main

import (
	"example.com/backend/examples/invitations"
	"example.com/backend/examples/invitations/jobs"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner: "invitations",
		Roles: []string{"app", "worker"},
		Base:  migrate.Input{FS: invitations.MigrationsFS, VerifySQL: invitations.VerifySQL},
		Extra: []migrate.Input{{FS: jobs.MigrationsFS, VerifySQL: jobs.VerifySQL}},
		River: jobsmigrate.Apply,
	}.Main()
}
