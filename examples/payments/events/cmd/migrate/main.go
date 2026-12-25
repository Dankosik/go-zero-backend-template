package main

import (
	"io/fs"

	"example.com/backend/examples/payments"
	"example.com/backend/examples/payments/events"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:           "payments",
		Roles:           []string{"app", "worker"},
		Migrations:      payments.MigrationsFS,
		ExtraMigrations: []fs.FS{events.MigrationsFS},
		VerifySQL:       payments.VerifySQL,
		ExtraVerifySQL:  []string{events.VerifySQL},
		River:           jobsmigrate.River{},
	}.Main()
}
