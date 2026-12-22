package main

import "example.com/backend/internal/platform/postgres/migrate"

func main() {
	migrate.Options{Owner: "booking", Roles: []string{"app"}}.Main()
}
