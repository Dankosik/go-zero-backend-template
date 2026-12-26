package main

import (
	"example.com/backend/examples/messaging/orders"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:           "orders",
		Roles:           []string{"app", "worker"},
		Base:            migrate.Input{FS: orders.MigrationsFS, VerifySQL: orders.VerifySQL},
		River:           jobsmigrate.Apply,
		SchemaVerifySQL: []string{jobsmigrate.VerifyWorkerWithAppEnqueueSQL, migrate.VerifyReceiptSQL},
	}.Main()
}
