package invitations

import "embed"

//go:embed migrations/*.sql
var MigrationsFS embed.FS

//go:embed verify.sql
var VerifySQL string
