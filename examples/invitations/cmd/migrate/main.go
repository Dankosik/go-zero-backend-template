package main

import (
	"example.com/backend/examples/invitations"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{
		Owner: "invitations",
		Roles: []string{"app"},
		Base:  migrate.Input{FS: invitations.MigrationsFS, VerifySQL: invitations.VerifySQL},
	}.Main()
}
