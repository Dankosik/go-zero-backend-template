package payments

import (
	"embed"

	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var MigrationsFS embed.FS

//go:embed verify.sql
var VerifySQL string

// MigrationOptions returns the migration configuration shared by the standalone
// and events commands.
func MigrationOptions() migrate.Options {
	return migrate.Options{
		Owner: "payments",
		Roles: []string{"app", "worker"},
		Base:  migrate.Input{FS: MigrationsFS, VerifySQL: VerifySQL},
		River: jobsmigrate.Apply,
	}
}
