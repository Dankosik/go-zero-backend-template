package main

import (
	"io/fs"

	"example.com/backend/examples/booking"
	"example.com/backend/examples/booking/jobs"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:           "booking",
		Roles:           []string{"app", "worker"},
		Migrations:      booking.MigrationsFS,
		ExtraMigrations: []fs.FS{jobs.MigrationsFS},
		VerifySQL:       booking.VerifySQL,
		ExtraVerifySQL:  []string{jobs.VerifySQL},
		River:           jobsmigrate.River{},
	}.Main()
}
