package payments

import (
	"embed"
	"io/fs"

	"example.com/backend/examples/payments/internal/paymentstate"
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
	return migrationOptions("profiles/local", paymentstate.SettlementLocal)
}

func EventsMigrations() migrate.Options {
	return migrationOptions("profiles/events", paymentstate.SettlementEvents)
}

func migrationOptions(path, expectedMode string) migrate.Options {
	files, err := fs.Sub(profiles, path)
	if err != nil {
		return migrate.Options{}
	}
	verifyMode := "SELECT mode = '" + expectedMode + "' FROM app.settlement_mode"
	return migrate.Options{
		Owner:           "payments",
		Roles:           []string{"app", "worker"},
		Base:            migrate.Input{FS: migrationFiles, VerifySQL: verifySQL},
		Extra:           []migrate.Input{{FS: files, VerifySQL: verifyMode}},
		River:           jobsmigrate.Apply,
		SchemaVerifySQL: []string{jobsmigrate.VerifyWorkerWithAppEnqueueSQL, migrate.VerifyReceiptSQL},
	}
}
