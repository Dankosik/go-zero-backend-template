package main

import (
	"example.com/backend/examples/booking/jobs"
	"example.com/backend/examples/booking/schema"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner: "booking",
		Roles: []string{"app", "worker"},
		Base:  migrate.Input{FS: schema.MigrationsFS, VerifySQL: schema.VerifySQL},
		Extra: []migrate.Input{{FS: jobs.MigrationsFS, VerifySQL: jobs.VerifySQL}},
		River: jobsmigrate.Apply,
	}.Main()
}
