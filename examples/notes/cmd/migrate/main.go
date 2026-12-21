package main

import "example.com/backend/internal/platform/postgres/migrate"

func main() {
	migrate.Options{Owner: "notes", Roles: []string{"app"}}.Main()
}
