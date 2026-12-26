package payments

import (
	"embed"
	"io/fs"

	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

//go:embed verify.sql
var verifySQL string

//go:embed profiles/*/*.sql
var profiles embed.FS

func LocalMigrations() migrate.Options {
	return migrationOptions("profiles/local", "SELECT mode = 'local' FROM app.settlement_mode")
}

func EventsMigrations() migrate.Options {
	return migrationOptions("profiles/events", "SELECT mode = 'events' FROM app.settlement_mode")
}

func migrationOptions(path, verifyMode string) migrate.Options {
	files, err := fs.Sub(profiles, path)
	if err != nil {
		return migrate.Options{}
	}
	return migrate.Options{
		Owner:           "payments",
		Roles:           []string{"app", "worker"},
		Base:            migrate.Input{FS: migrationFiles, VerifySQL: verifySQL},
		Extra:           []migrate.Input{{FS: files, VerifySQL: verifyMode}},
		River:           jobsmigrate.Apply,
		SchemaVerifySQL: []string{jobsmigrate.VerifyWorkerWithAppEnqueueSQL, migrate.VerifyReceiptSQL},
	}
}
