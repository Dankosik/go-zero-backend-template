package main

import (
	"io/fs"

	"example.com/backend/examples/booking/jobs"
	"example.com/backend/examples/booking/schema"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:           "booking",
		Roles:           []string{"app", "worker"},
		Migrations:      schema.MigrationsFS,
		ExtraMigrations: []fs.FS{jobs.MigrationsFS},
		VerifySQL:       schema.VerifySQL,
		ExtraVerifySQL:  []string{jobs.VerifySQL},
		River:           jobsmigrate.River{},
	}.Main()
}
