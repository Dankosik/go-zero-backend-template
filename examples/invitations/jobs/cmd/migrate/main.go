package main

import (
	"example.com/backend/examples/invitations"
	"example.com/backend/examples/invitations/jobs"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:           "invitations",
		Roles:           []string{"app", "worker"},
		Base:            invitations.Migrations(),
		Extra:           []migrate.Input{{FS: jobs.MigrationsFS, VerifySQL: jobs.VerifySQL}},
		River:           jobsmigrate.Apply,
		SchemaVerifySQL: []string{jobsmigrate.VerifyWorkerWithAppEnqueueSQL, migrate.VerifyMailWithAppEnqueueSQL},
	}.Main()
}
