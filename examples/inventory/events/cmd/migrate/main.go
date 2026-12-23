package main

import "example.com/backend/internal/platform/postgres/migrate"

func main() {
	migrate.Options{Owner: "inventory", Roles: []string{"app", "worker"}, Extension: "events"}.Main()
}
