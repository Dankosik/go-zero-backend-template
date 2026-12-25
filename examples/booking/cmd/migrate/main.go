package main

import (
	"example.com/backend/examples/booking"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner:      "booking",
		Roles:      []string{"app"},
		Migrations: booking.MigrationsFS,
		VerifySQL:  booking.VerifySQL,
	}.Main()
}
