package main

import (
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	migrate.Options{Owner: "projection", Roles: []string{"worker"}, River: jobsmigrate.River{}}.Main()
}
