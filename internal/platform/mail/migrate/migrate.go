package mailmigrate

import (
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func AppProducer(owner string, base, extra migrate.Input) migrate.Options {
	return migrate.Options{
		Owner:           owner,
		Roles:           []string{"app", "worker"},
		Base:            base,
		Extra:           []migrate.Input{extra},
		River:           jobsmigrate.Apply,
		SchemaVerifySQL: []string{jobsmigrate.VerifyWorkerWithAppEnqueueSQL, migrate.VerifyMailWithAppEnqueueSQL},
	}
}
