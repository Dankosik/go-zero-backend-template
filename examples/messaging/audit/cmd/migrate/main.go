package main

import "example.com/backend/internal/platform/postgres/migrate"

func main() {
	migrate.Main("audit", []string{"worker"}, nil)
}
