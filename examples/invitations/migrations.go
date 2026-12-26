package invitations

import (
	"embed"

	"example.com/backend/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

//go:embed verify.sql
var verifySQL string

// Migrations returns the base schema's migration files and postcondition query.
func Migrations() migrate.Input {
	return migrate.Input{FS: migrationFiles, VerifySQL: verifySQL}
}
